"use strict";
var __decorate = (this && this.__decorate) || function (decorators, target, key, desc) {
    var c = arguments.length, r = c < 3 ? target : desc === null ? desc = Object.getOwnPropertyDescriptor(target, key) : desc, d;
    if (typeof Reflect === "object" && typeof Reflect.decorate === "function") r = Reflect.decorate(decorators, target, key, desc);
    else for (var i = decorators.length - 1; i >= 0; i--) if (d = decorators[i]) r = (c < 3 ? d(r) : c > 3 ? d(target, key, r) : d(target, key)) || r;
    return c > 3 && r && Object.defineProperty(target, key, r), r;
};
Object.defineProperty(exports, "__esModule", { value: true });
exports.QueueModule = void 0;
const common_1 = require("@nestjs/common");
const config_1 = require("@nestjs/config");
const bullmq_1 = require("bullmq");
const ioredis_1 = require("ioredis");
const queue_constants_1 = require("./queue.constants");
let QueueModule = class QueueModule {
};
exports.QueueModule = QueueModule;
exports.QueueModule = QueueModule = __decorate([
    (0, common_1.Global)(),
    (0, common_1.Module)({
        providers: [
            {
                provide: queue_constants_1.QUEUE_CONNECTION,
                inject: [config_1.ConfigService],
                useFactory: (configService) => {
                    return new ioredis_1.default({
                        host: configService.get('REDIS_HOST') || '127.0.0.1',
                        port: Number(configService.get('REDIS_PORT') || 6379),
                        maxRetriesPerRequest: null,
                        enableReadyCheck: false,
                    });
                },
            },
            {
                provide: queue_constants_1.TRAINING_NOTIFICATION_QUEUE,
                inject: [queue_constants_1.QUEUE_CONNECTION],
                useFactory: (connection) => {
                    return new bullmq_1.Queue(queue_constants_1.QUEUE_NAME.TRAINING_NOTIFICATION, {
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
        exports: [queue_constants_1.QUEUE_CONNECTION, queue_constants_1.TRAINING_NOTIFICATION_QUEUE],
    })
], QueueModule);
//# sourceMappingURL=queue.module.js.map