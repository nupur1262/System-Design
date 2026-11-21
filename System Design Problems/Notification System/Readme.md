# 🔔 Notification System — System Design

> **Study Note:** Problem #1 in the System Design Interview prep series.  
> Open [`NotificationSystem.excalidraw`](./NotificationSystem.excalidraw) in [Excalidraw](https://excalidraw.com) to view the full interactive diagram.

---

## 📐 Architecture Diagram

![Notification System Architecture](./Untitled-2026-03-19-1103.png)

---

## 📋 Requirements

### Functional Requirements

1. Clients can send **critical notifications instantly**.
2. Clients can send notifications over **Push, Email, or SMS**.
3. Users can set **notification preferences** (per-channel opt-outs, quiet hours) that are checked before every send.
4. Clients can send **promotional notifications** (batch/scheduled).
5. Create, update and **manage notification templates** with dynamic content.
6. **Track Delivery Status** of every notification.

### Non-Functional Requirements

1. **Critical Notifications** must be delivered instantly — **< 2 seconds**.
2. **Promotional Notifications** should be delivered within **5–10 seconds**.
3. **Guarantee at-least-once delivery** for critical notifications.
4. System must scale to **800k critical** and **200k promotional** notifications per second.
5. **Availability >> Consistency** (prioritize uptime over strict consistency).

---

## 🧩 Core Entities

| Entity | Description |
|---|---|
| **Client** | The service/application sending notifications (e.g. Uber, Swiggy) |
| **Notification** | The message being sent — has type, channel, payload, status |
| **User** | The end recipient with their channel preferences |

---

## 🏗️ High-Level Architecture

```
Client
  │
  ▼
API Gateway (Auth · Rate Limiting · Routing)
  │                          │
  ▼                          ▼
User Preference         Notification Service ──► Template Service ──► Template DB
Service                      │
  │                          ▼
  ├── User Pref Cache    Notification Queue (Kafka)
  └── User Pref DB           │
                        ┌────┴────────────────────────┐
                        │  WORKERS (critical + promo)  │
                        └────┬────────────────────────┘
                             │
              ┌──────────────┼──────────────┐
              ▼              ▼              ▼              ▼
            APN            FCM         SMS Service   Email Service
       (Apple Push)  (Firebase FCM)
              │              │              │              │
            iOS           Android          SMS           Email
```

**Delivery Tracking Path:**
```
Notifications DB (Outbox) ──► CDC Pipeline ──► Delivery Status Queue
                                                       │
                                               Delivery Consumer
                                                       │
                                           Notification Event DB ──► Analytics Service
```

---

## 🔌 API Design

```http
# Send a notification
POST /api/v1/notifications
{
  "templateId": "...",
  "channels": ["email", "push"],
  "priority": "critical",
  "userIds": ["user1", "user2"],
  "scheduledAt": "2024-01-01T10:00:00Z"
}

# Check delivery status
GET /api/v1/notifications/{notificationId}/status

# Template Management
POST /api/v1/templates
GET  /api/v1/templates/{templateId}/{version}

# User Preferences
PUT /api/v1/preferences
{
  "externalUserId": "abc",
  "clientId": "uber",
  "preferences": {
    "email": true,
    "sms": false,
    "push": true
  }
}
```

---

## 🗄️ Data Models

### `Notifications` Table
| Column | Type | Notes |
|---|---|---|
| `notification_id` | UUID | Primary key |
| `client_id` | String | Which client sent it |
| `external_user_id` | String | Target user |
| `template_id` | UUID | FK to Templates |
| `channel` | Enum | email / sms / push |
| `payload` | JSON | Rendered content |
| `status` | Enum | Scheduled → Pending → Sent → Delivered / Failed / Cancelled |
| `priority` | Enum | critical / promotional |
| `last_updated_at` | Timestamp | |

### `Notifications_Outbox` Table
| Column | Type | Notes |
|---|---|---|
| `outbox_id` | UUID | Primary key |
| `notification_id` | UUID | FK to Notifications |
| `event_type` | String | e.g. `notification.sent` |
| `payload` | JSON | Event data |
| `created_at` | Timestamp | |

### `User_Preference` Table (Postgres)
| Column | Type | Notes |
|---|---|---|
| `id` | UUID | Primary key |
| `client_id` | String | |
| `external_user_id` | String | |
| `preferences` | JSONB | `{"email": true, "sms": false, "push": true}` |
| `updated_at` | Timestamp | |

### `Templates` Table (Postgres)
| Column | Type | Notes |
|---|---|---|
| `template_id` | UUID | Primary key |
| `name` | String | |
| `type` | Enum | transactional / promotional |
| `channel` | Enum | email / sms / push |
| `content` | Text | Template body with `{{variables}}` |
| `variables` | JSON | List of required variable keys |
| `version` | Int | For versioning |
| `is_active` | Boolean | |
| `created_at` | Timestamp | |
| `updated_at` | Timestamp | |

---

## 📨 Kafka Topics

### Critical Notifications
```
notifications.critical.email
notifications.critical.sms
notifications.critical.push
```

### Promotional Notifications
```
notifications.promotional.email
notifications.promotional.sms
notifications.promotional.push
```

### Infrastructure Topics
```
notifications.retry   ← Failed messages retried here
notifications.dlq     ← Dead Letter Queue for permanently failed messages
```

---

## 🔑 Key Design Decisions

### 1. Priority Separation via Kafka Topics
Critical and promotional notifications have **separate Kafka topics and worker pools**. This ensures promotional traffic never starves critical alerts — OTP or fraud alerts always go through even under heavy promo load.

### 2. Outbox Pattern for Reliable Event Publishing
The `Notifications_Outbox` table uses the **Transactional Outbox Pattern**. When a notification is written to the DB, an outbox record is also written in the same transaction. A CDC (Change Data Capture) pipeline then reads from the outbox and publishes to Kafka — guaranteeing **at-least-once delivery** without dual-write failures.

### 3. User Preference Cache
User preferences are cached (Redis) to avoid a DB hit on every notification. Since preferences change infrequently, a **write-through or TTL-based cache** keeps latency low without stale-data issues.

### 4. Workers are Stateless & Horizontally Scalable
Workers read from Kafka, check user preferences, render the template, and call the third-party provider (APN/FCM/SMS/Email). Being stateless allows auto-scaling per topic independently.

### 5. Retry & DLQ Strategy
- **Workers** retry transient failures (e.g., provider 429/503) with **exponential backoff**.
- After N retries, messages land in the **Dead Letter Queue (DLQ)** for manual inspection or alerting.

### 6. Delivery Status Tracking
Third-party providers send **webhooks** back to the system. These events hit the **Delivery Status Queue**, processed by the **Delivery Consumer** that updates `Notification Event DB`. Analytics then reads from this for dashboards and SLA reporting.

---

## 🌐 Third-Party Integrations

| Channel | Provider | Notes |
|---|---|---|
| iOS Push | **APN** (Apple Push Notification) | Certificate-based auth |
| Android Push | **FCM** (Firebase Cloud Messaging) | Google OAuth token |
| SMS | SMS Service | Twilio / AWS SNS etc. |
| Email | Email Service | SendGrid / SES etc. |

---

## 📊 Scale Estimates

| Metric | Value |
|---|---|
| Critical notifications/sec | **800,000** |
| Promotional notifications/sec | **200,000** |
| Critical delivery SLA | **< 2 seconds** |
| Promotional delivery SLA | **5–10 seconds** |
| Delivery guarantee | **At-least-once** |

---

## 📁 Files

| File | Description |
|---|---|
| [`NotificationSystem.excalidraw`](./NotificationSystem.excalidraw) | Full interactive diagram — open in [Excalidraw](https://excalidraw.com) |
| [`Untitled-2026-03-19-1103.png`](./Untitled-2026-03-19-1103.png) | Exported diagram (PNG) — rendered above |

---

*Last updated: November 2026 · Part of the System Design Interview Prep series*
