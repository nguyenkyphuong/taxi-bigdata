#!/bin/zsh
# Render báo cáo (Word/PDF/HTML) + chèn trang bìa vào Word + sinh slide.
set -e
cd "$(dirname "$0")"
~/Applications/quarto/bin/quarto render
../.venv/bin/python scripts/make_cover.py
../.venv/bin/python scripts/make_slides.py
if [ -f scripts/make_kich_ban.py ]; then ../.venv/bin/python scripts/make_kich_ban.py; fi
rm -rf _output/figures
