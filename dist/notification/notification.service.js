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
exports.NotificationService = void 0;
const common_1 = require("@nestjs/common");
const bullmq_1 = require("bullmq");
const ioredis_1 = require("ioredis");
const queue_constants_1 = require("../queue/queue.constants");
let NotificationService = class NotificationService {
    constructor(queue, redis) {
        this.queue = queue;
        this.redis = redis;
        this.notificationIdSeq = 'notification:id:seq';
    }
    notificationKey(notificationId) {
        return `notification:${notificationId}`;
    }
    adminUnreadKey(adminUserId) {
        return `notification:admin:${adminUserId}:unread`;
    }
    async getUnreadNotifications(adminUserId) {
        const notificationIds = await this.redis.smembers(this.adminUnreadKey(adminUserId));
        const unreadList = [];
        for (const idRaw of notificationIds) {
            const id = Number(idRaw);
            if (Number.isNaN(id)) {
                continue;
            }
            const raw = await this.redis.get(this.notificationKey(id));
            if (!raw) {
                await this.redis.srem(this.adminUnreadKey(adminUserId), String(id));
                continue;
            }
            unreadList.push(JSON.parse(raw));
        }
        unreadList.sort((a, b) => a.createdAt < b.createdAt ? 1 : -1);
        return {
            unreadList,
            unreadCount: unreadList.length,
        };
    }
    async readNotification(notificationId, adminUserId) {
        const key = this.notificationKey(notificationId);
        const raw = await this.redis.get(key);
        if (!raw) {
            throw new common_1.NotFoundException('Notification not found.');
        }
        const data = JSON.parse(raw);
        if (data.adminUserId !== adminUserId) {
            throw new common_1.NotFoundException('Notification not found for this admin user.');
        }
        data.status = 'READ';
        data.readAt = new Date().toISOString();
        await this.redis.set(key, JSON.stringify(data), 'EX', 60 * 60 * 24 * 30);
        await this.redis.srem(this.adminUnreadKey(adminUserId), String(notificationId));
        return {
            notificationId,
            status: 'READ',
        };
    }
    async publishTrainingStartNotification(data) {
        const eventName = data.eventName || 'TrainingStartAlarm';
        const notificationIds = [];
        for (const adminUserId of data.adminUserIds) {
            const notificationId = Number(await this.redis.incr(this.notificationIdSeq));
            const payloadToStore = {
                notificationId,
                adminUserId,
                eventType: 'TRAINING_START',
                status: 'UNREAD',
                payload: data,
                createdAt: new Date().toISOString(),
            };
            await this.redis.set(this.notificationKey(notificationId), JSON.stringify(payloadToStore), 'EX', 60 * 60 * 24 * 30);
            await this.redis.sadd(this.adminUnreadKey(adminUserId), String(notificationId));
            await this.queue.add(queue_constants_1.JOB_NAME.TRAINING_START, {
                notificationId,
                adminUserId,
                eventName,
                payload: {
                    notificationId,
                    userId: data.userId,
                    trainingId: data.trainingId,
                    courseId: data.courseId,
                    stepId: data.stepId,
                    trainingMode: data.trainingMode,
                },
            }, {
                jobId: `training-start-${notificationId}`,
                attempts: 3,
                backoff: {
                    type: 'exponential',
                    delay: 1000,
                },
            });
            notificationIds.push(notificationId);
        }
        return notificationIds;
    }
    async markDelivered(notificationId) {
        const raw = await this.redis.get(this.notificationKey(notificationId));
        if (!raw) {
            return;
        }
        const data = JSON.parse(raw);
        data.deliveredAt = new Date().toISOString();
        await this.redis.set(this.notificationKey(notificationId), JSON.stringify(data), 'EX', 60 * 60 * 24 * 30);
    }
    async onModuleDestroy() {
        if (this.queue) {
            await this.queue.close();
        }
    }
};
exports.NotificationService = NotificationService;
exports.NotificationService = NotificationService = __decorate([
    (0, common_1.Injectable)(),
    __param(0, (0, common_1.Inject)(queue_constants_1.TRAINING_NOTIFICATION_QUEUE)),
    __param(1, (0, common_1.Inject)(queue_constants_1.QUEUE_CONNECTION)),
    __metadata("design:paramtypes", [bullmq_1.Queue,
        ioredis_1.default])
], NotificationService);
//# sourceMappingURL=notification.service.js.map