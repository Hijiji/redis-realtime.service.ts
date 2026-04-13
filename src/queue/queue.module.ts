import { Global, Module } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Queue } from 'bullmq';
import IORedis from 'ioredis';
import {
  QUEUE_CONNECTION,
  QUEUE_NAME,
  TRAINING_NOTIFICATION_QUEUE,
} from './queue.constants';

@Global()
@Module({
  providers: [
    {
      provide: QUEUE_CONNECTION,
      inject: [ConfigService],
      useFactory: (configService: ConfigService) => {
        return new IORedis({
          host: configService.get<string>('REDIS_HOST') || '127.0.0.1',
          port: Number(configService.get<string>('REDIS_PORT') || 6379),
          maxRetriesPerRequest: null,
          enableReadyCheck: false,
        });
      },
    },
    {
      provide: TRAINING_NOTIFICATION_QUEUE,
      inject: [QUEUE_CONNECTION],
      useFactory: (connection: IORedis) => {
        return new Queue(QUEUE_NAME.TRAINING_NOTIFICATION, {
          connection,
          defaultJobOptions: {
            removeOnComplete: 500,
            removeOnFail: 2000,
            attempts: 5,
            backoff: {
              type: 'exponential',
              delay: 1000,
            },
          },
        });
      },
    },
  ],
  exports: [QUEUE_CONNECTION, TRAINING_NOTIFICATION_QUEUE],
})
export class QueueModule {}
