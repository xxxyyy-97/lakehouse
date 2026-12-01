#!/bin/sh
set -eu

apk add --no-cache gettext > /dev/null

rm -f /usr/share/hue/desktop/conf/hue.ini
echo "Rendering hue.ini.tpl"
envsubst < /templates/hue.ini.tpl > /usr/share/hue/desktop/conf/hue.ini

ls -la /usr/share/hue/desktop/conf
