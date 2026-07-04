const { Telegraf } = require('telegraf');
const Redis = require('ioredis');
const amqp = require('amqplib');
const { Pool } = require('pg');
const express = require('express');

const app = express();
const port = process.env.PORT || 3000;

// Инициализация систем из твоих ключей (переменных окружения)
const db = new Pool({ connectionString: process.env.DATABASE_URL });
const redis = new Redis(process.env.REDIS_URL);
const bot = new Telegraf(process.env.TELEGRAM_TOKEN);

// Веб-сервер для проверки статуса
app.get('/', (req, res) => {
    res.send('Система Veris работает в штатном режиме 🏆');
});

async function startSystem() {
    try {
        // 1. Проверяем связь с базой (Supabase)
        await db.query('SELECT NOW()');
        console.log('✅ СЕЙФ: База данных PostgreSQL подключена');

        // 2. Проверяем кэш (Upstash)
        await redis.set('system_status', 'online');
        console.log('✅ ОХРАННИК: Redis кэш подключен');

        // 3. Проверяем брокер (CloudAMQP)
        const mqConnection = await amqp.connect(process.env.RABBITMQ_URL);
        console.log('✅ КОНВЕЙЕР: RabbitMQ очередь активна');

        // 4. Запускаем бота
        bot.start((ctx) => ctx.reply('Добро пожаловать в Veris! Ядро системы успешно запущено.'));
        bot.launch();
        console.log('✅ ИНТЕРФЕЙС: Telegram Бот готов к работе');

        app.listen(port, () => {
            console.log(`🚀 Сервер Робота запущен на порту ${port}`);
        });

    } catch (error) {
        console.error('❌ Ошибка критического узла:', error);
    }
}

// Запуск при старте сервера
startSystem();
