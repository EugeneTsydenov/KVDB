<div align="center">

# 🗄️ KVDB

**Шардированное хранилище «ключ — значение» в оперативной памяти на Go**

![Go Version](https://img.shields.io/badge/Go-1.25.3+-00ADD8?logo=go&logoColor=white)
![Status](https://img.shields.io/badge/status-work%20in%20progress-orange)
![License](https://img.shields.io/badge/license-MIT-blue)

</div>

## 📖 О проекте

KVDB — учебный проект, вдохновлённый Redis. Текущая версия работает на одном узле. Сервер хранит данные в памяти, обслуживает TCP-соединения параллельно и обменивается с клиентом пакетами Protobuf.

Сервер, TCP-клиент, CLI и benchmark находятся в `kvdb/`. В монорепозитории также запланированы `frontend/` для веб-интерфейса в духе Redis Insight и `backend/` для его API.

## ✨ Возможности

- `PING`, `GET`, `SET`, `SETNX` и `DEL`.
- `TTL`, `EXPIRE` и фоновая очистка истёкших записей.
- `KEYS` с фильтрацией по регулярному выражению.
- `BATCH` для последовательного выполнения группы команд в одном запросе.
- `MULTI`, `EXEC` и `DISCARD` для транзакций на одном TCP-соединении. Хранилище выполняет очередь `EXEC` под блокировками затронутых шардов.

Lua, распределение данных между узлами, репликация и восстановление после отказов запланированы. [Видение проекта](adept/wiki/VISION.md)

## 🚀 Быстрый запуск

Для сборки и запуска нужен Go 1.25.3 или новее. Из корня репозитория запусти сервер на порту `9000`.

```sh
go -C kvdb run ./cmd/server
```

В другом терминале можно проверить обычные команды и транзакцию.

```sh
go -C kvdb run ./cmd/cli ping
go -C kvdb run ./cmd/cli set greeting hello
go -C kvdb run ./cmd/cli get greeting
printf 'MULTI\nSET counter 10\nGET counter\nEXEC\n' | go -C kvdb run ./cmd/cli -i
```

В режиме `-i` CLI читает по одной команде из stdin и использует одно TCP-соединение до конца ввода. Адрес по умолчанию — `127.0.0.1:9000`. Его можно сменить флагом `-addr`, а дедлайн запроса — флагом `-timeout`.

## 🛠 Инструменты разработки

Команды Task выполняются из корня монорепозитория. Для прямого запуска Go используй `go -C kvdb`, например `go -C kvdb test -v -race ./...`. Docker-образ сервера собирается из корня командой `docker build -t kvdb ./kvdb`.

- **Task** — запуск задач из `Taskfile.yml`. [Установка Task](https://taskfile.dev/installation/)
- **golangci-lint** — статический анализ и форматирование. [Установка golangci-lint](https://golangci-lint.run/welcome/install/)
- **Buf** — проверка и генерация кода по схеме Protobuf. [Установка Buf](https://buf.build/docs/cli/installation/)

| Команда | Описание |
| :--- | :--- |
| `task` | Показать справку и список доступных задач |
| `task test` | Запустить тесты пакетов с проверкой гонок (`-race`) |
| `task test:short` | Запустить тесты пакетов с флагом `-short` |
| `task test:cover` | Запустить тесты и создать HTML-отчёт о покрытии |
| `task bench` | Запустить Go-бенчмарки |
| `task lint` | Проверить качество кода с помощью `golangci-lint` |
| `task fmt` | Отформатировать код через `golangci-lint fmt` |
| `task deps` | Загрузить и привести в порядок зависимости Go-модуля |
| `task clean` | Удалить временные файлы сборки и отчёты о покрытии |
| `task proto:lint` | Проверить Protobuf-схемы с помощью Buf |
| `task proto:format` | Отформатировать Protobuf-схемы |
| `task proto:build` | Проверить сборку Protobuf-схем |
| `task proto:generate` | Сгенерировать Go-код из Protobuf-схем |
| `task proto:push` | Опубликовать Protobuf-схемы в Buf Schema Registry |

## 📁 Структура проекта

```text
kvdb/
  cmd/server/     # Запуск TCP-сервера
  cmd/cli/        # Командная строка
  cmd/benchmark/  # Нагрузочная утилита
  internal/       # Протокол, клиент, сервер, обработчик и хранилище
  api/proto/      # Схема Protobuf
  docs/           # Контракт протокола и примеры
adept/wiki/       # Требования и видение проекта
```

- [Протокол TCP и Protobuf](kvdb/docs/PROTOCOL.md)
- [Спецификация требований](adept/wiki/SOFTWARE_REQUIREMENTS_SPEC.md)
- [Техническое задание](adept/wiki/TECHNICAL_TASK.md)

## 📜 Лицензия

MIT
