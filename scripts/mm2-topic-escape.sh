#!/usr/bin/env bash
# mm2-topic-escape.sh - print topic names as MM2 allow-list lines ("." -> "\\.").
#   scripts/mm2-topic-escape.sh app.events.foo cdc.db1.public.table1
# Paste the output into <src>-><dst>.topics (add ", \" to the line before), then run
# scripts/mm2-config-check.py on the rendered file.
for t in "$@"; do printf '    %s, \\\n' "$(printf '%s' "$t" | sed 's/\./\\\\./g')"; done
