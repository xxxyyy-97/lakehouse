#!/bin/sh
set -eu

. /usr/local/bin/render.sh

rm -f /usr/share/hue/desktop/conf/hue.ini
echo "Rendering hue.ini.tpl"
render /templates/hue.ini.tpl /usr/share/hue/desktop/conf/hue.ini

ls -la /usr/share/hue/desktop/conf
