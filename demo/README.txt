CloudDrive — работающий локальный прототип инвариантов
===================================================

Запуск из корня проекта:
    python3 demo/server.py --port 8765

Открыть http://127.0.0.1:8765
На macOS также можно запустить demo/start.command двойным щелчком.
Python 3.9+; установка пакетов не требуется. Остановка: Ctrl+C в терминале.
Если порт занят: python3 demo/server.py --port 8766

Что фактически работает
----------------------
Это учебный стенд на Python ThreadingHTTPServer, SQLite и локальных файлах,
с настоящими HTTP-запросами, транзакциями, байтами файлов и фоновым worker.
Проектный стек Go / PostgreSQL / Ceph / Kafka здесь НЕ развёрнут.
Стенд демонстрирует механизмы и инварианты, а не производительность,
отказоустойчивость или интеграцию этих продуктов.

1. Upload принимает исходные байты файла, а не имитирует загрузку таймером.
   Blob создаётся эксклюзивно по UUID; сервер никогда его не перезаписывает.
   Файл с тем же именем создаёт новую независимую immutable-версию.
2. В одной SQLite-транзакции сохраняются QUARANTINED-версия, резерв квоты,
   ключ идемпотентности и событие outbox. Проверка суммы квоты выполняется
   на каждом commit; параллельные запросы не могут превысить лимит.
3. Worker читает durable outbox с задержкой 1,25 с для наблюдения карантина.
   Он заново вычисляет SHA-256 и сравнивает с хешем принятых байтов.
   В одной транзакции фиксирует READY/BLOCKED, изменение used/reserved,
   запись inbox и завершение outbox. Начатая работа возобновляется после
   перезапуска процесса. Пауза тоже сохраняется в SQLite.
4. Повторная доставка того же event_id безопасна: уникальная запись inbox
   исключает повторное списание/резервирование и повторное изменение версии.
5. Idempotency-Key связан с именем, размером и SHA-256. Повтор такого же
   upload возвращает исходный file_id, не создаёт версию и не меняет квоту.
   Другие байты/имя с тем же ключом дают 409 IDEMPOTENCY_CONFLICT.
6. Скачиваются только READY-версии, с повторной проверкой SHA-256.
   Старая READY-версия доступна, пока новая версия того же имени в карантине.
   Content-Disposition безопасно передаёт имя, включая кириллицу.
7. Share создаёт случайный токен для конкретной READY-версии. Каждый запрос
   проверяет отзыв ссылки и READY. После revoke ссылка возвращает HTTP 410.
8. История реальных операций и счётчики outbox/inbox показываются из SQLite.

Квота: 10 MiB = 10 485 760 байт. Один файл: до 5 MiB = 5 242 880 байт.
READY-версии учитываются в used, QUARANTINED — в reserved. BLOCKED не
расходует квоту. Старые READY-версии продолжают расходовать квоту.

Честное ограничение проверки файлов
---------------------------------
Антивируса в этом стенде НЕТ. ClamAV и внешние сервисы НЕ используются.
Реализованы только SHA-256 контроль целостности и учебная блокировка,
если байты содержат ASCII-подстроку EICAR либо CLOUDDRIVE_DEMO_BLOCK.
Поэтому READY означает «целостность совпала, демо-маркеры отсутствуют»,
а НЕ «файл безопасен» и НЕ «пройден антивирус». Обычные вредоносные файлы
данная проверка не обнаруживает. Для показа используйте безопасный текст
demo/block-marker.txt; настоящий вредоносный файл не нужен.

Другие ограничения
------------------
Один локальный пользователь; нет входа, ролей, TLS, реального object storage,
брокера сообщений, репликации, полнотекстового поиска, UI удаления файлов,
срока жизни ссылок или фоновой очистки старых версий. Blob immutable в
модели API; владелец ОС способен вручную менять файлы. Сервер сверяет SHA
при выдаче и блокирует скачивание изменённых байтов. Токены ссылок хранятся
в локальной SQLite. Транзакция SQLite и fsync blob не образуют общей
распределённой транзакции: авария до commit может оставить неучтённый blob.
Такой blob не доступен через API и не расходует квоту.

Данные хранятся только в demo/.data/demo.sqlite3 и demo/.data/blobs/.
Не помещайте в стенд конфиденциальные данные. Сервер слушает только
127.0.0.1 и проверяет Host/Origin; ссылки предназначены для этого компьютера.
Кнопка сброса очищает только данные демонстрации и UUID blobs, а не проект.
POST /api/reset не удаляет каталоги рекурсивно. --data-dir предназначен
для отдельного тестового каталога; интеграционные тесты используют tempfile.

Сценарий защиты (примерно 2 минуты)
-----------------------------------
1. Запустить сервер. Нажать сброс, затем приостановить worker.
2. Загрузить sample-report.txt. Показать реальные имя/размер, QUARANTINED,
   reserved и pending outbox. Скачивание ещё запрещено.
3. Повторить тот же HTTP upload с тем же Idempotency-Key: file_id и квота
   сохранятся. UI может иметь отдельную кнопку повтора последнего запроса.
4. Возобновить worker: через 1,25 с появятся SHA-256, READY, used вместо
   reserved и inbox_processed=1. Скачать исходный файл.
5. Приостановить worker и загрузить изменённый файл с тем же именем, но новым
   ключом. Версия 2 в карантине; скачивание READY-версии 1 продолжает работать.
   Для готового примера можно последовательно выбрать samples/v1/report.txt
   и samples/v2/report.txt: у них одно имя и разные исходные байты.
6. Повторить событие FILE_UPLOADED: после обработки появится DUPLICATE_IGNORED,
   used не удвоится, inbox_processed не вырастет для того же event_id.
7. Создать ссылку, открыть её, отозвать; повторное открытие получает 410.
8. Загрузить block-marker.txt: BLOCKED и освобождённый резерв. Объяснить,
   что это демонстрационный маркер, а не антивирусная проверка.

API
---
GET  /api/state
POST /api/upload                         raw bytes
     X-File-Name: encodeURIComponent(name)
     Idempotency-Key: unique-key
GET  /api/files/{id}/download             READY only
POST /api/files/{id}/share                {} -> {url, token}
GET  /s/{token}                          READY + not revoked
POST /api/shares/{token}/revoke           {}
POST /api/worker/pause                   {"paused": true/false}
POST /api/events/{event_id}/retry         {} -> 202
POST /api/reset                          {}

POST control endpoints accept JSON. Upload is not multipart/form-data.
Upload returns 201 {file: {...}, idempotent: false}; a matching replay
returns 200 with the same file_id and idempotent: true. Errors are JSON
{error: human-readable text, code: stable code}. Quota/conflict/not-ready
returns 409, oversized upload 413, revoked link 410, missing resource 404.
GET /api/state includes files, quota {limit, used, reserved}, events,
worker {paused}, counters {outbox_pending, inbox_processed}. Event fields:
id, event_id, name/type/event_type, message/details, status, delivery_status,
file_id, created_at, retryable. Use retryable FILE_UPLOADED.id for retry.

Automated verification
----------------------
    python3 demo/test_server.py

Tests start a real HTTP server with isolated temporary SQLite/blobs and
verify byte-exact download, SHA-256, immutable versions, quarantine gate,
idempotency conflict/replay, max size, concurrent quota reservations,
marker blocking/reserve release, durable outbox across process restart,
duplicate inbox handling, real share download and revocation.

The default worker delay is visible for presentation. --worker-delay can
adjust it without changing semantics.
