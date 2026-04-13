# redis-realtime-service

Redis 기반 기능만 분리한 NestJS 프로젝트입니다.

## 포함 기능

- 협업 실시간 동기화
- Redis Pub/Sub 기반 이벤트 전파
- Redis 상태/버전 관리 + 5분 스냅샷 + 재접속 동기화(`CollabSyncRequest`)
- Redis Queue(BullMQ) 기반 알림 발행/소비
- 관리자 실시간 알림 소켓 전달 + 미확인 알림 조회/읽음 API

## 제외 기능

- 원래 프로젝트의 인증/권한/도메인(훈련, 회원, 파일 등) 기능
- DB 연동

## 실행 방법

```bash
cd redis-realtime-service
npm install
cp .env.example .env
npm run start:dev
```

## 환경 변수

- `PORT` (기본 3100)
- `WS_CORS_ORIGIN` (기본 `*`)
- `REDIS_HOST` (기본 `127.0.0.1`)
- `REDIS_PORT` (기본 `6379`)
- `NOTIFICATION_WORKER_ENABLED` (기본 `true`)
- `NOTIFICATION_WORKER_CONCURRENCY` (기본 `5`)

## 알림 API

### 훈련 시작 알림 발행

`POST /notification/training-start`

```json
{
  "userId": "trainee-1",
  "trainingId": 101,
  "courseId": 2,
  "stepId": 5,
  "trainingMode": "C",
  "adminUserIds": ["admin-1", "admin-2"]
}
```

### 관리자 미확인 알림 조회

`GET /notification/unread/:adminUserId`

### 알림 읽음 처리

`PATCH /notification/read/:notificationId`

```json
{
  "adminUserId": "admin-1"
}
```

## 소켓 이벤트

### 관리자 등록

- client -> server: `AdminRegister` `{ adminUserId }`
- server -> client: `AdminRegisterResult`

### 협업 룸

- client -> server: `CollabJoin` `{ groupId }`
- client -> server: `CollabLeave` `{ groupId }`
- client -> server: `CooTrainingAccept` `{ groupId, trainingId, trainingName }`
- client -> server: `ForceCooTrainingExit` `{ groupId?, reason?, userList? }`

### 협업 상태 이벤트

- `GroupAuthoringOwn`
- `SharePosition`
- `GroupStepMove`
- `GroupCourseMove`

### 재동기화

- client -> server: `CollabSyncRequest` `{ groupId }`
- server -> client: `CollabSyncResult`

### 관리자 알림 수신

- server -> admin socket: `TrainingStartAlarm`
