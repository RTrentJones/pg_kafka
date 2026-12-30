#!/usr/bin/env bash
# `apt-get update` for the CI jobs, against only the archives they install from.
#
# The hosted runner image lists third-party repositories no job installs from
# (packages.microsoft.com, the Azure CLI, Git LFS, ...); one of them answering 403 or 5xx
# failed `apt-get update`, and with it the job. Those lists are moved aside first; Ubuntu's
# own (`ubuntu.sources`, `/etc/apt/sources.list`) and the PostgreSQL archive (pgdg, which
# setup-pg adds afterwards) stay. A failure of those is still fatal: nothing here is
# `|| true`. Transient errors get three retries.
set -euo pipefail

disabled=/etc/apt/sources.list.d.disabled
sudo mkdir -p "$disabled"
shopt -s nullglob
for f in /etc/apt/sources.list.d/*; do
  case "$(basename "$f")" in
    ubuntu*.sources | ubuntu*.list | pgdg*) ;;
    *)
      echo "apt-update: not using $(basename "$f")"
      sudo mv "$f" "$disabled/"
      ;;
  esac
done

sudo apt-get -o Acquire::Retries=3 update
