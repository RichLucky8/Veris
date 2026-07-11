import { Injectable, BadRequestException, InternalServerErrorException } from '@nestjs/common';
import * as crypto from 'crypto';
import Redis from 'ioredis';
import { HttpService } from '@nestjs/axios'; // Предполагается использование @nestjs/axios
import { firstValueFrom } from 'rxjs';
import { LedgerService } from './ledger.service'; // Существующий сервис двойной записи

@Injectable()
export class ExchangeRatesService {
  // Маржа платформы: 2.0% для покрытия рисков и заработка
  private readonly PLATFORM_MARGIN = 0.02; 
  // Время жизни зафиксированного курса: 30 секунд для защиты от волатильности
  private readonly QUOTE_TTL_SECONDS = 30; 

  constructor(
    private readonly redis: Redis, // Наш "Охранник" на базе Upstash
    private readonly httpService: HttpService,
    private readonly ledgerService: LedgerService
  ) {}

  /**
   * 1. ПОЛУЧЕНИЕ И ФИКСАЦИЯ ОНЛАЙН-КУРСА (Fiat <-> Crypto)
   */
  async getExchangeQuote(params: {
    fromCurrency: string;
    toCurrency: string;
    amount: number;
    direction: 'FIAT_TO_CRYPTO' | 'CRYPTO_TO_FIAT';
  }) {
    try {
      // Имитация или реальный запрос к API ChangeNOW (/v1/exchange/estimate)
      // В реальном коде: const response = await firstValueFrom(this.httpService.get(`...`));
      const estimatedMarketRate = 92.50; // Базовый рыночный курс (например, USDT/RUB)

      let finalClientRate = estimatedMarketRate;

      // Алгоритм применения маржи
      if (params.direction === 'FIAT_TO_CRYPTO') {
        // Продаем крипту клиенту дороже рынка
        finalClientRate = estimatedMarketRate * (1 + this.PLATFORM_MARGIN);
      } else {
        // Покупаем крипту у клиента дешевле рынка
        finalClientRate = estimatedMarketRate * (1 - this.PLATFORM_MARGIN);
      }

      // Округление фиатной части до копеек/центов во избежание потери точности JS
      const totalToReceive = Math.round(params.amount * finalClientRate * 100) / 100;

      // Генерация защищенного токена котировки
      const quoteId = crypto.randomUUID();
      const quoteData = {
        rate: finalClientRate,
        fromCurrency: params.fromCurrency,
        toCurrency: params.toCurrency,
        direction: params.direction,
        amount: params.amount,
        totalToReceive
      };

      // Сохраняем в Redis с жестким TTL. Защита от проигрыша при резком скачке курса.
      await this.redis.set(
        `quote:${quoteId}`,
        JSON.stringify(quoteData),
        'EX',
        this.QUOTE_TTL_SECONDS
      );

      return {
        quoteId,
        validForSeconds: this.QUOTE_TTL_SECONDS,
        rate: finalClientRate,
        totalToReceive
      };
    } catch (error) {
      throw new InternalServerErrorException(`Не удалось получить курс: ${error.message}`);
    }
  }

  /**
   * 2. ИСПОЛНЕНИЕ ОБМЕНА ПО ЗАФИКСИРОВАННОМУ КУРСУ
   */
  async executeExchange(quoteId: string, fromAccountId: string, toAccountId: string, idempotencyKey: string) {
    // Проверка идемпотентности запроса в Redis
    const isNewRequest = await this.redis.set(`idemp:exec:${idempotencyKey}`, 'PROCESSING', 'EX', 86400);
    if (!isNewRequest) throw new BadRequestException('Дублирующий запрос обмена отклонен');

    // Извлекаем зафиксированную котировку
    const cachedQuote = await this.redis.get(`quote:${quoteId}`);
    if (!cachedQuote) {
      throw new BadRequestException('Срок действия курса истек. Запросите новый курс для защиты от волатильности.');
    }

    const quote = JSON.parse(cachedQuote);

    try {
      // Суммы переводятся в BigInt (копейки/центы) для безопасных вычислений в СУБД
      const finalAmountInCents = BigInt(Math.round(quote.amount * 100));

      // Передаем управление в LedgerService для проведения безопасной транзакции двойной записи
      const txResult = await this.ledgerService.transferFunds({
        fromAccountId,
        toAccountId,
        amount: Number(finalAmountInCents),
        reference: idempotencyKey,
        description: `Exchange ${quote.fromCurrency} to ${quote.toCurrency} at rate ${quote.rate}`
      });

      // Стираем котировку, чтобы её нельзя было использовать повторно
      await this.redis.del(`quote:${quoteId}`);
      await this.redis.set(`idemp:exec:${idempotencyKey}`, 'COMPLETED', 'EX', 86400);

      return {
        status: 'SUCCESS',
        transactionId: txResult.entryId,
        exchangedAmount: quote.amount,
        receivedAmount: quote.totalToReceive
      };
    } catch (error) {
      await this.redis.del(`idemp:exec:${idempotencyKey}`);
      throw new InternalServerErrorException(`Ошибка при исполнении обмена: ${error.message}`);
    }
  }
}
