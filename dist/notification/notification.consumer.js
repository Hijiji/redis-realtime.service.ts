"use strict";
var __decorate = (this && this.__decorate) || function (decorators, target, key, desc) {
    var c = arguments.length, r = c < 3 ? target : desc === null ? desc = Object.getOwnPropertyDescriptor(target, key) : desc, d;
    if (typeof Reflect === "object" && typeof Reflect.decorate === "function") r = Reflect.decorate(decorators, target, key, desc);
    else for (var i = decorators.length - 1; i >= 0; i--) if (d = decorators[i]) r = (c < 3 ? d(r) : c > 3 ? d(target, key, r) : d(target, key)) || r;
    return c > 3 && r && Object.defineProperty(target, key, r), r;
};
var __metadata = (this && this.__metadata) || function (k, v) {
    if (typeof Reflect === "object" && typeof Reflect.metadata === "function") return Reflect.metadata(k, v);
};
var __param = (this && this.__param) || function (paramIndex, decorator) {
    return function (target, key) { decorator(target, key, paramIndex); }
};
Object.defineProperty(exports, "__esModule", { value: true });
exports.NotificationConsumer = void 0;
const common_1 = require("@nestjs/common");
const config_1 = require("@nestjs/config");
const bullmq_1 = require("bullmq");
const ioredis_1 = require("ioredis");
const realtime_gateway_1 = require("../realtime/realtime.gateway");
const queue_constants_1 = require("../queue/queue.constants");
const notification_service_1 = require("./notification.service");
let NotificationConsumer = class NotificationConsumer {
    constructor(connection, configService, realtimeGateway, notificationService) {
        this.connection = connection;
        this.configService = configService;
        this.realtimeGateway = realtimeGateway;
        this.notificationService = notificationService;
    }
    async onModuleInit() {
        const enabled = (this.configService.get('NOTIFICATION_WORKER_ENABLED') || 'true') ===
            'true';
        if (!enabled) {
            return;
        }
        this.worker = new bullmq_1.Worker(queue_constants_1.QUEUE_NAME.TRAINING_NOTIFICATION, async (job) => this.process(job), {
            connection: this.connection,
            concurrency: Number(this.configService.get('NOTIFICATION_WORKER_CONCURRENCY') || 5),
        });
    }
    async process(job) {
        if (job.name !== queue_constants_1.JOB_NAME.TRAINING_START) {
            return;
        }
        const { notificationId, adminUserId, eventName, payload } = job.data || {};
        const delivered = this.realtimeGateway.emitToAdminByUserId(adminUserId, eventName, payload);
        if (notificationId && delivered) {
            await this.notificationService.markDelivered(Number(notificationId));
        }
    }
    async onModuleDestroy() {
        if (this.worker) {
            await this.worker.close();
        }
    }
};
exports.NotificationConsumer = NotificationConsumer;
exports.NotificationConsumer = NotificationConsumer = __decorate([
    (0, common_1.Injectable)(),
    __param(0, (0, common_1.Inject)(queue_constants_1.QUEUE_CONNECTION)),
    __metadata("design:paramtypes", [ioredis_1.default,
        config_1.ConfigService,
        realtime_gateway_1.RealtimeGateway,
        notification_service_1.NotificationService])
], NotificationConsumer);
//# sourceMappingURL=notification.consumer.js.map