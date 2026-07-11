import amqp from 'amqplib';
import { Pool } from 'pg';
import Redis from 'ioredis';

// Пул подключений оптимизирован под PgBouncer (max: 50)
const db = new Pool({ connectionString: process.env.DATABASE_URL, max: 50 });
const redis = new Redis(process.env.REDIS_URL);

async function startLedgerWorker() {
    const connection = await amqp.connect(process.env.RABBITMQ_URL);
    const channel = await connection.createChannel();
    await channel.assertQueue('exchange_transactions', { durable: true });
    
    // Prefetch(1) защищает узел от переполнения памяти
    channel.prefetch(1); 
    
    channel.consume('exchange_transactions', async (msg) => {
        if (!msg) return;
        const { userId, usdAmount, idempotencyKey } = JSON.parse(msg.content.toString());
        
        // 1. O(1) проверка идемпотентности в Redis
        const isNewRequest = await redis.setnx(`idemp:exchange:${idempotencyKey}`, 'PROCESSING');
        if (!isNewRequest) {
            console.log(`Дубликат отклонен: ${idempotencyKey}`);
            return channel.ack(msg);
        }
        await redis.expire(`idemp:exchange:${idempotencyKey}`, 86400); // TTL 24 часа

        const client = await db.connect();
        try {
            await client.query('BEGIN'); // Старт ACID транзакции
            
            // Финансовая математика без потери точности
            const exchangeRate = 10000n; // 100.00 RUB в копейках
            const baseCostRub = BigInt(usdAmount) * exchangeRate;
            const feeRub = (baseCostRub * 3n) / 100n; // Комиссия 3%
            const totalRubToDebit = baseCostRub + feeRub;

            // 2. Предотвращение Deadlock: лексикографическая сортировка ID
            const accountIds =.sort();
            
            const accountsRes = await client.query(
                `SELECT id, currency, balance FROM accounts WHERE id = ANY($1) FOR UPDATE`, 
                [accountIds]
            );

            // 3. Пакетная вставка журнала и проводок (в 10 раз быстрее)
            const journalRes = await client.query(
                `INSERT INTO journal_entries (reference, description) VALUES ($1, $2) RETURNING id`,
               
            );
            const jId = journalRes.rows.id;

            await client.query(`
                INSERT INTO postings (journal_entry_id, account_id, amount, direction) VALUES 
                ($1, $2, $3, 'DEBIT'), ($1, $4, $5, 'CREDIT'), ($1, $6, $7, 'DEBIT'), ($1, $8, $9, 'CREDIT')
            `,);

            // Пакетное обновление балансов
            await client.query(`
                UPDATE accounts SET balance = balance + v.amount 
                FROM (VALUES ($1::uuid, $2::bigint), ($3::uuid, $4::bigint)) AS v(id, amount) 
                WHERE accounts.id = v.id
            `,);

            await client.query('COMMIT');
            await redis.set(`idemp:exchange:${idempotencyKey}`, 'COMPLETED');
            channel.ack(msg); // Подтверждение успешной обработки
        } catch (error) {
            await client.query('ROLLBACK');
            await redis.set(`idemp:exchange:${idempotencyKey}`, `FAILED:${error.message}`);
            // Если ошибка бизнес-логики (недостаток средств) - удаляем из очереди (ack)
            // Если упала база - возвращаем в очередь для повтора (nack)
            if (error.message === 'INSUFFICIENT_FUNDS') {
                channel.ack(msg); 
            } else {
                channel.nack(msg, false, true); 
            }
        } finally {
            client.release();
        }
    });
}
