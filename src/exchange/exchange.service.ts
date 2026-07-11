import { Injectable, BadRequestException, InternalServerErrorException } from '@nestjs/common';
import * as crypto from 'crypto';
import Redis from 'ioredis';
import { LedgerService } from '../ledger/ledger.service';

@Injectable()
export class ExchangeRatesService {
  private readonly QUOTE_TTL_SECONDS = 30; // Время жизни курса: 30 секунд (Защита от волатильности)[cite: 3]

  constructor(
    private readonly redis: Redis, // Подключение к Upstash Redis[cite: 3]
    private readonly ledgerService: LedgerService
  ) {}

  /**
   * УМНЫЙ КАЛЬКУЛЯТОР МАРЖИ
   * Автоматически определяет процент в зависимости от объема сделки (в эквиваленте USD).
   */
  private calculateDynamicMargin(volumeInUsd: number): number {
    if (volumeInUsd < 10000) {
      return 0.028; // 2.8% для мелких розничных чеков (до $10k)
    }
    if (volumeInUsd >= 10000 && volumeInUsd < 100000) {
      return 0.020; // 2.0% для среднего B2B оборота ($10k - $100k)
    }
    return 0.012; // 1.2% для крупных оптовиков (от $100k и выше)
  }

  async getExchangeQuote(params: { fromCurrency: string; toCurrency: string; amount: number; direction: 'FIAT_TO_CRYPTO' | 'CRYPTO_TO_FIAT' }) {
    try {
      const estimatedMarketRate = 92.50; // Базовый рыночный курс (запрос к API ChangeNOW)[cite: 3]
      
      // 1. Вычисляем объем сделки в долларовом эквиваленте (USDT), чтобы понять, какой тариф применить
      let volumeInUsd = 0;
      if (params.fromCurrency === 'USDT') {
        volumeInUsd = params.amount;
      } else {
        // Если клиент отдает рубли, делим сумму на курс, чтобы получить объем в USD
        volumeInUsd = params.amount / estimatedMarketRate; 
      }

      // 2. Получаем нашу точную динамическую комиссию
      const currentMargin = this.calculateDynamicMargin(volumeInUsd);

      // 3. Применяем комиссию к рыночному курсу
      let finalClientRate = estimatedMarketRate;
      if (params.direction === 'FIAT_TO_CRYPTO') {
        finalClientRate = estimatedMarketRate * (1 + currentMargin); // Продаем крипту дороже[cite: 3]
      } else {
        finalClientRate = estimatedMarketRate * (1 - currentMargin); // Покупаем крипту дешевле[cite: 3]
      }

      const totalToReceive = Math.round(params.amount * finalClientRate * 100) / 100;
      const quoteId = crypto.randomUUID(); // Генерация уникального ID[cite: 3]
      
      const quoteData = { 
        rate: finalClientRate, 
        appliedMargin: currentMargin, // Сохраняем информацию о том, какую комиссию мы взяли
        fromCurrency: params.fromCurrency, 
        toCurrency: params.toCurrency, 
        amount: params.amount, 
        totalToReceive 
      };

      // Фиксируем котировку в кэше[cite: 3]
      await this.redis.set(`quote:${quoteId}`, JSON.stringify(quoteData), 'EX', this.QUOTE_TTL_SECONDS);

      return { 
        quoteId, 
        validForSeconds: this.QUOTE_TTL_SECONDS, 
        clientRate: finalClientRate, 
        marginPercent: `${(currentMargin * 100).toFixed(1)}%`, // Возвращаем клиенту/в логи процент
        totalToReceive 
      };
    } catch (error) {
      throw new InternalServerErrorException(`Ошибка котировки: ${error.message}`);
    }
  }

  async executeExchange(quoteId: string, fromAccountId: string, toAccountId: string, idempotencyKey: string) {
    // Проверка идемпотентности: защита от двойных списаний[cite: 3]
    const isNewRequest = await this.redis.set(`idemp:exec:${idempotencyKey}`, 'PROCESSING', 'EX', 86400);
    if (!isNewRequest) throw new BadRequestException('Дублирующий запрос обмена отклонен');

    const cachedQuote = await this.redis.get(`quote:${quoteId}`);
    if (!cachedQuote) throw new BadRequestException('30 секунд истекли! Курс изменился, запросите новый.'); // Защита от потерь[cite: 3]

    const quote = JSON.parse(cachedQuote);
    try {
      const finalAmountInCents = BigInt(Math.round(quote.amount * 100));

      // Проводка через Сейф (двойная запись)[cite: 3]
      const txResult = await this.ledgerService.transferFunds({
        fromAccountId, 
        toAccountId, 
        amount: Number(finalAmountInCents), 
        reference: idempotencyKey, 
        description: `Обмен ${quote.amount} ${quote.fromCurrency} -> ${quote.toCurrency}. Маржа платформы: ${quote.appliedMargin}`
      });

      await this.redis.del(`quote:${quoteId}`); // Стираем котировку[cite: 3]
      return { status: 'SUCCESS', receivedAmount: quote.totalToReceive, txId: txResult.entryId };
    } catch (error) {
      await this.redis.del(`idemp:exec:${idempotencyKey}`);
      throw new InternalServerErrorException(error.message);
    }
  }
}

