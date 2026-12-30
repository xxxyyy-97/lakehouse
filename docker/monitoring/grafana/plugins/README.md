# Grafana плагины (ручная установка)

## Зачем это нужно

Grafana в проекте НЕ качает плагины из интернета: доступ до grafana.com из
контейнера нестабилен (GCS отдаёт connection reset), а строка
`GF_INSTALL_PLUGINS=grafana-clickhouse-datasource` при неудачной загрузке роняет
весь Grafana с ошибкой `plugin.backgroundinstaller: ... Failed`.

Поэтому плагины кладутся сюда руками, а compose монтирует папку в
`/var/lib/grafana/plugins`. Наличие плагина в каталоге отключает попытку
скачивания при старте.

## Как добавить/обновить плагин

1. Скачать zip последней версии:
   - основной путь (с хоста Windows, браузером):
     https://grafana.com/api/plugins/grafana-clickhouse-datasource/versions/latest/download
   - запасной путь (если grafana.com недоступен — релизы на GitHub):
     https://github.com/grafana/clickhouse-datasource/releases
     (взять asset `...linux_amd64.zip`)
   - из WSL:
     curl -fL -o plugin.zip \
       "https://github.com/grafana/clickhouse-datasource/releases/latest/download/grafana-clickhouse-datasource-<версия>.linux_amd64.zip"

2. Распаковать В ЭТУ папку так, чтобы получилась директория с именем,
   совпадающим с id плагина:
   unzip plugin.zip && rm plugin.zip

   Имя папки должно быть БЕЗ суффикса версии:
   plugins/
   ├── README.md
   └── grafana-clickhouse-datasource/   <- так правильно

3. Пересоздать контейнер:
   docker compose up -d --force-recreate grafana

4. Проверить: docker logs grafana --tail 20
   Строк "Installing plugins" быть не должно, Grafana стартует с
   "HTTP Server Listen ... :3000".

```bash
mkdir -p monitoring/grafana/plugins && cd monitoring/grafana/plugins
curl -fL --connect-timeout 15 -o plugin.zip \
  "https://grafana.com/api/plugins/grafana-clickhouse-datasource/versions/latest/download"
unzip plugin.zip && rm plugin.zip
```

## Правила

- Не включать GF_INSTALL_PLUGINS в compose — при недоступном grafana.com
  это роняет Grafana.
- Обновлять плагин = заменить папку на новую (сначала rm -rf старой).
- В git папки плагинов можно не коммитить (лёгкие качаются повторно,
  тяжёлые держать в git — плохая практика); если чекините — добавьте
  в .gitignore только zip-файлы.

