#!/bin/sh
# render SRC DST — подставляет ${VAR} из окружения (alpine без gettext).
# Неопределённые ${VAR} остаются литералом. $VAR без скобок не поддерживается.
render() {
  awk '{
    line = $0
    out = ""
    while ((i = index(line, "${")) > 0) {
      out = out substr(line, 1, i - 1)
      rest = substr(line, i)
      if (match(rest, /^\$\{[A-Za-z_][A-Za-z0-9_]*\}/)) {
        name = substr(rest, 3, RLENGTH - 3)
        out = out ((name in ENVIRON) ? ENVIRON[name] : substr(rest, 1, RLENGTH))
        line = substr(rest, RLENGTH + 1)
      } else {
        out = out "${"
        line = substr(rest, 3)
      }
    }
    print out line
  }' "$1" > "$2"
}
