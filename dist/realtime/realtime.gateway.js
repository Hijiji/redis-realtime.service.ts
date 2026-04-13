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
exports.RealtimeGateway = void 0;
const common_1 = require("@nestjs/common");
const websockets_1 = require("@nestjs/websockets");
const ioredis_1 = require("ioredis");
const socket_io_1 = require("socket.io");
const collab_realtime_service_1 = require("../collab/collab-realtime.service");
const queue_constants_1 = require("../queue/queue.constants");
const dto_1 = require("./dto");
let RealtimeGateway = class RealtimeGateway {
    constructor(collabRealtimeService, redis) {
        this.collabRealtimeService = collabRealtimeService;
        this.redis = redis;
        this.collabEventPattern = 'collab:room:*:events';
        this.pubsubServerId = `srv-${process.pid}-${Math.random()
            .toString(36)
            .slice(2, 10)}`;
        this.connectedSockets = {};
        this.adminSocketsByUserId = new Map();
    }
    async onModuleInit() {
        this.redisPub = this.redis.duplicate();
        this.redisSub = this.redis.duplicate();
        await this.redisSub.psubscribe(this.collabEventPattern);
        this.redisSub.on('pmessage', (_pattern, channel, message) => this.handleCollabPubSubMessage(channel, message));
    }
    async onModuleDestroy() {
        if (this.redisSub) {
            await this.redisSub.punsubscribe(this.collabEventPattern);
            await this.redisSub.quit();
        }
        if (this.redisPub) {
            await this.redisPub.quit();
        }
    }
    handleConnection(socket) {
        this.connectedSockets[socket.id] = socket;
        socket.emit('Connected', { socketId: socket.id });
    }
    handleDisconnect(socket) {
        const adminUserId = socket.data?.adminUserId;
        if (adminUserId) {
            this.removeAdminSocket(adminUserId, socket.id);
        }
        delete this.connectedSockets[socket.id];
    }
    collabChannel(groupId) {
        return `collab:room:${groupId}:events`;
    }
    async publishCollabEnvelope(groupId, eventName, envelope) {
        if (!this.redisPub) {
            throw new common_1.BadRequestException('Redis publisher is not initialized.');
        }
        await this.redisPub.publish(this.collabChannel(groupId), JSON.stringify({ eventName, envelope }));
    }
    async emitCollabEvent(groupId, eventName, payload, socket, statePatch) {
        await this.collabRealtimeService.ensureRoomActive(groupId);
        const version = await this.collabRealtimeService.nextVersion(groupId);
        if (statePatch) {
            await this.collabRealtimeService.patchState(groupId, statePatch);
        }
        const envelope = {
            ...payload,
            groupId,
            serverVersion: version,
            serverTs: new Date().toISOString(),
            sourceServerId: this.pubsubServerId,
            sourceSocketId: socket.id,
        };
        await this.publishCollabEnvelope(groupId, eventName, envelope);
        return envelope;
    }
    async handleCollabPubSubMessage(channel, message) {
        try {
            const roomMatch = channel.match(/^collab:room:(.+):events$/);
            if (!roomMatch) {
                return;
            }
            const groupId = roomMatch[1];
            const { eventName, envelope } = JSON.parse(message);
            if (!eventName || !envelope) {
                return;
            }
            this.server.to(groupId).emit(eventName, envelope);
            if (envelope.sourceServerId === this.pubsubServerId &&
                typeof envelope.sourceSocketId === 'string') {
                const sourceSocket = this.connectedSockets[envelope.sourceSocketId];
                if (sourceSocket?.data?.groupId === groupId) {
                    this.server.to(envelope.sourceSocketId).emit(eventName, envelope);
                }
            }
        }
        catch {
        }
    }
    addAdminSocket(adminUserId, socketId) {
        const existing = this.adminSocketsByUserId.get(adminUserId) || new Set();
        existing.add(socketId);
        this.adminSocketsByUserId.set(adminUserId, existing);
    }
    removeAdminSocket(adminUserId, socketId) {
        const existing = this.adminSocketsByUserId.get(adminUserId);
        if (!existing) {
            return;
        }
        existing.delete(socketId);
        if (existing.size === 0) {
            this.adminSocketsByUserId.delete(adminUserId);
            return;
        }
        this.adminSocketsByUserId.set(adminUserId, existing);
    }
    emitToAdminByUserId(adminUserId, eventName, payload) {
        const socketIds = this.adminSocketsByUserId.get(adminUserId);
        if (!socketIds || socketIds.size === 0) {
            return false;
        }
        socketIds.forEach((socketId) => {
            this.server.to(socketId).emit(eventName, payload);
        });
        return true;
    }
    async adminRegister(data, socket) {
        if (!data?.adminUserId) {
            throw new common_1.BadRequestException('adminUserId is required.');
        }
        socket.data.adminUserId = data.adminUserId;
        this.addAdminSocket(data.adminUserId, socket.id);
        socket.emit('AdminRegisterResult', { adminUserId: data.adminUserId });
    }
    async collabJoin(data, socket) {
        await socket.join(data.groupId);
        socket.data.groupId = data.groupId;
        socket.emit('CollabJoinResult', { groupId: data.groupId });
    }
    async collabLeave(data, socket) {
        await socket.leave(data.groupId);
        if (socket.data.groupId === data.groupId) {
            socket.data.groupId = undefined;
        }
        socket.emit('CollabLeaveResult', { groupId: data.groupId });
    }
    async cooTrainingAccept(data) {
        await this.collabRealtimeService.initRoomState(data.groupId, {
            groupId: data.groupId,
            trainingId: data.trainingId,
            trainingName: data.trainingName,
            stepId: 0,
            courseId: 0,
            authoringPositions: {},
        });
        this.server.in(data.groupId).emit('CooTrainingAcceptResult', {
            groupId: data.groupId,
        });
    }
    async forceCooTrainingExit(data, socket) {
        const groupId = data.groupId || socket.data?.groupId;
        if (!groupId) {
            throw new common_1.BadRequestException('groupId is required.');
        }
        const reason = data.reason || 'ADMIN_FORCE_EXIT';
        await this.collabRealtimeService.markRoomForcedEnd(groupId, reason);
        const version = await this.collabRealtimeService.nextVersion(groupId);
        await this.publishCollabEnvelope(groupId, 'ForceCooTrainingExit', {
            groupId,
            reason,
            serverVersion: version,
            serverTs: new Date().toISOString(),
            sourceServerId: this.pubsubServerId,
            sourceSocketId: socket.id,
        });
        await this.collabRealtimeService.removeActiveRoom(groupId);
        this.server.to(groupId).emit('ForceCooTrainingExit', {
            groupId,
            reason,
            serverVersion: version,
            serverTs: new Date().toISOString(),
        });
        (data.userList || []).forEach((userId) => {
            this.server.emit('ForceCooTrainingExitUser', { userId, groupId, reason });
        });
    }
    async groupAuthoringOwn(data, socket) {
        const groupId = socket.data?.groupId;
        if (!groupId) {
            throw new common_1.BadRequestException('groupId is required.');
        }
        await this.emitCollabEvent(groupId, 'GroupAuthoringOwn', data, socket, {
            lastAuthoringOwn: data,
        });
    }
    async sharePosition(data, socket) {
        const groupId = socket.data?.groupId;
        if (!groupId) {
            throw new common_1.BadRequestException('groupId is required.');
        }
        const authoringPositions = await this.collabRealtimeService.upsertAuthoringPosition(groupId, data);
        await this.emitCollabEvent(groupId, 'SharePosition', data, socket, {
            lastSharedPosition: data,
            authoringPositions,
        });
    }
    async groupStepMove(data, socket) {
        const groupId = socket.data?.groupId;
        if (!groupId) {
            throw new common_1.BadRequestException('groupId is required.');
        }
        await this.emitCollabEvent(groupId, 'GroupStepMove', data, socket, {
            stepId: data.stepId,
        });
    }
    async groupCourseMove(data, socket) {
        const groupId = socket.data?.groupId;
        if (!groupId) {
            throw new common_1.BadRequestException('groupId is required.');
        }
        await this.emitCollabEvent(groupId, 'GroupCourseMove', data, socket, {
            courseId: data.courseId,
        });
    }
    async collabSyncRequest(data, socket) {
        const groupId = data.groupId || socket.data?.groupId;
        if (!groupId) {
            throw new common_1.BadRequestException('groupId is required.');
        }
        socket.emit('CollabSyncResult', await this.collabRealtimeService.getSyncState(groupId));
    }
};
exports.RealtimeGateway = RealtimeGateway;
__decorate([
    (0, websockets_1.WebSocketServer)(),
    __metadata("design:type", socket_io_1.Server)
], RealtimeGateway.prototype, "server", void 0);
__decorate([
    __param(0, (0, websockets_1.ConnectedSocket)()),
    __metadata("design:type", Function),
    __metadata("design:paramtypes", [socket_io_1.Socket]),
    __metadata("design:returntype", void 0)
], RealtimeGateway.prototype, "handleConnection", null);
__decorate([
    __param(0, (0, websockets_1.ConnectedSocket)()),
    __metadata("design:type", Function),
    __metadata("design:paramtypes", [socket_io_1.Socket]),
    __metadata("design:returntype", void 0)
], RealtimeGateway.prototype, "handleDisconnect", null);
__decorate([
    (0, websockets_1.SubscribeMessage)('AdminRegister'),
    __param(0, (0, websockets_1.MessageBody)()),
    __param(1, (0, websockets_1.ConnectedSocket)()),
    __metadata("design:type", Function),
    __metadata("design:paramtypes", [Object, socket_io_1.Socket]),
    __metadata("design:returntype", Promise)
], RealtimeGateway.prototype, "adminRegister", null);
__decorate([
    (0, websockets_1.SubscribeMessage)('CollabJoin'),
    __param(0, (0, websockets_1.MessageBody)()),
    __param(1, (0, websockets_1.ConnectedSocket)()),
    __metadata("design:type", Function),
    __metadata("design:paramtypes", [dto_1.CollabJoinDto,
        socket_io_1.Socket]),
    __metadata("design:returntype", Promise)
], RealtimeGateway.prototype, "collabJoin", null);
__decorate([
    (0, websockets_1.SubscribeMessage)('CollabLeave'),
    __param(0, (0, websockets_1.MessageBody)()),
    __param(1, (0, websockets_1.ConnectedSocket)()),
    __metadata("design:type", Function),
    __metadata("design:paramtypes", [dto_1.CollabJoinDto,
        socket_io_1.Socket]),
    __metadata("design:returntype", Promise)
], RealtimeGateway.prototype, "collabLeave", null);
__decorate([
    (0, websockets_1.SubscribeMessage)('CooTrainingAccept'),
    __param(0, (0, websockets_1.MessageBody)()),
    __metadata("design:type", Function),
    __metadata("design:paramtypes", [dto_1.CollabAcceptRoomDto]),
    __metadata("design:returntype", Promise)
], RealtimeGateway.prototype, "cooTrainingAccept", null);
__decorate([
    (0, websockets_1.SubscribeMessage)('ForceCooTrainingExit'),
    __param(0, (0, websockets_1.MessageBody)()),
    __param(1, (0, websockets_1.ConnectedSocket)()),
    __metadata("design:type", Function),
    __metadata("design:paramtypes", [dto_1.ForceCooTrainingExitDto,
        socket_io_1.Socket]),
    __metadata("design:returntype", Promise)
], RealtimeGateway.prototype, "forceCooTrainingExit", null);
__decorate([
    (0, websockets_1.SubscribeMessage)('GroupAuthoringOwn'),
    __param(0, (0, websockets_1.MessageBody)()),
    __param(1, (0, websockets_1.ConnectedSocket)()),
    __metadata("design:type", Function),
    __metadata("design:paramtypes", [Object, socket_io_1.Socket]),
    __metadata("design:returntype", Promise)
], RealtimeGateway.prototype, "groupAuthoringOwn", null);
__decorate([
    (0, websockets_1.SubscribeMessage)('SharePosition'),
    __param(0, (0, websockets_1.MessageBody)()),
    __param(1, (0, websockets_1.ConnectedSocket)()),
    __metadata("design:type", Function),
    __metadata("design:paramtypes", [Object, socket_io_1.Socket]),
    __metadata("design:returntype", Promise)
], RealtimeGateway.prototype, "sharePosition", null);
__decorate([
    (0, websockets_1.SubscribeMessage)('GroupStepMove'),
    __param(0, (0, websockets_1.MessageBody)()),
    __param(1, (0, websockets_1.ConnectedSocket)()),
    __metadata("design:type", Function),
    __metadata("design:paramtypes", [Object, socket_io_1.Socket]),
    __metadata("design:returntype", Promise)
], RealtimeGateway.prototype, "groupStepMove", null);
__decorate([
    (0, websockets_1.SubscribeMessage)('GroupCourseMove'),
    __param(0, (0, websockets_1.MessageBody)()),
    __param(1, (0, websockets_1.ConnectedSocket)()),
    __metadata("design:type", Function),
    __metadata("design:paramtypes", [Object, socket_io_1.Socket]),
    __metadata("design:returntype", Promise)
], RealtimeGateway.prototype, "groupCourseMove", null);
__decorate([
    (0, websockets_1.SubscribeMessage)('CollabSyncRequest'),
    __param(0, (0, websockets_1.MessageBody)()),
    __param(1, (0, websockets_1.ConnectedSocket)()),
    __metadata("design:type", Function),
    __metadata("design:paramtypes", [dto_1.CollabSyncRequestDto,
        socket_io_1.Socket]),
    __metadata("design:returntype", Promise)
], RealtimeGateway.prototype, "collabSyncRequest", null);
exports.RealtimeGateway = RealtimeGateway = __decorate([
    (0, websockets_1.WebSocketGateway)({
        cors: {
            origin: process.env.WS_CORS_ORIGIN || '*',
        },
    }),
    __param(1, (0, common_1.Inject)(queue_constants_1.QUEUE_CONNECTION)),
    __metadata("design:paramtypes", [collab_realtime_service_1.CollabRealtimeService,
        ioredis_1.default])
], RealtimeGateway);
//# sourceMappingURL=realtime.gateway.js.map