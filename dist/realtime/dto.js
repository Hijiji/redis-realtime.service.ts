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
Object.defineProperty(exports, "__esModule", { value: true });
exports.CollabAcceptRoomDto = exports.ForceCooTrainingExitDto = exports.CollabSyncRequestDto = exports.CollabJoinDto = void 0;
const class_validator_1 = require("class-validator");
class CollabJoinDto {
}
exports.CollabJoinDto = CollabJoinDto;
__decorate([
    (0, class_validator_1.IsString)(),
    (0, class_validator_1.IsNotEmpty)(),
    __metadata("design:type", String)
], CollabJoinDto.prototype, "groupId", void 0);
class CollabSyncRequestDto {
}
exports.CollabSyncRequestDto = CollabSyncRequestDto;
__decorate([
    (0, class_validator_1.IsString)(),
    (0, class_validator_1.IsNotEmpty)(),
    __metadata("design:type", String)
], CollabSyncRequestDto.prototype, "groupId", void 0);
class ForceCooTrainingExitDto {
}
exports.ForceCooTrainingExitDto = ForceCooTrainingExitDto;
__decorate([
    (0, class_validator_1.IsOptional)(),
    (0, class_validator_1.IsString)(),
    __metadata("design:type", String)
], ForceCooTrainingExitDto.prototype, "groupId", void 0);
__decorate([
    (0, class_validator_1.IsOptional)(),
    (0, class_validator_1.IsString)(),
    __metadata("design:type", String)
], ForceCooTrainingExitDto.prototype, "reason", void 0);
__decorate([
    (0, class_validator_1.IsOptional)(),
    (0, class_validator_1.IsArray)(),
    __metadata("design:type", Array)
], ForceCooTrainingExitDto.prototype, "userList", void 0);
class CollabAcceptRoomDto {
}
exports.CollabAcceptRoomDto = CollabAcceptRoomDto;
__decorate([
    (0, class_validator_1.IsString)(),
    (0, class_validator_1.IsNotEmpty)(),
    __metadata("design:type", String)
], CollabAcceptRoomDto.prototype, "groupId", void 0);
__decorate([
    (0, class_validator_1.IsString)(),
    (0, class_validator_1.IsNotEmpty)(),
    __metadata("design:type", String)
], CollabAcceptRoomDto.prototype, "trainingName", void 0);
__decorate([
    (0, class_validator_1.IsNumber)(),
    __metadata("design:type", Number)
], CollabAcceptRoomDto.prototype, "trainingId", void 0);
//# sourceMappingURL=dto.js.map