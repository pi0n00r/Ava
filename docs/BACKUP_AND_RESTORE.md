# Backup and restore

Run the backup from the repository root as the database-owning user or root.
Set the database paths to their actual host paths when the deployment uses
custom mounts. The completion marker covers only the files in this example;
add any enabled integration state and the handoff journal separately.

```bash
#!/bin/bash
# backup.sh - Run from the repository root
set -euo pipefail
umask 077

BACKUP_DIR="${BACKUP_DIR:-/backups/ai-voice-agent}"
AGENTS_DB_HOST_PATH="${AGENTS_DB_HOST_PATH:-./data/operator/agents.db}"
HISTORY_DB_HOST_PATH="${HISTORY_DB_HOST_PATH:-./data/call_history.db}"

mkdir -p "$BACKUP_DIR"
BACKUP_PATH=$(mktemp -d "$BACKUP_DIR/backup_$(date +%Y%m%d_%H%M%S)_XXXXXX")
mkdir -m 700 "$BACKUP_PATH/config" "$BACKUP_PATH/operator"

install -m 600 .env "$BACKUP_PATH/.env"
install -m 600 config/ai-agent.yaml "$BACKUP_PATH/config/ai-agent.yaml"
if [ -f config/ai-agent.local.yaml ]; then
  install -m 600 config/ai-agent.local.yaml "$BACKUP_PATH/config/ai-agent.local.yaml"
fi
for file in docker-compose*.yml; do
  install -m 600 "$file" "$BACKUP_PATH/"
done

python3 scripts/backup_sqlite.py "$AGENTS_DB_HOST_PATH" "$BACKUP_PATH/operator/agents.db"
python3 scripts/backup_sqlite.py "$HISTORY_DB_HOST_PATH" "$BACKUP_PATH/call_history.db"

touch "$BACKUP_PATH/COMPLETE"
echo "Configuration/Agent/History backup completed: $BACKUP_PATH"
```

To schedule the script, provision its private log first:

```bash
# Prepare backup scheduling
umask 077
chmod 700 ./backup.sh
install -d -m 700 "$HOME/.local/state/ava"
touch "$HOME/.local/state/ava/backup.log"
chmod 600 "$HOME/.local/state/ava/backup.log"
```

```bash
# Daily backup at 2 AM
0 2 * * * cd "/path/to/AVA-AI-Voice-Agent-for-Asterisk" && ./backup.sh >> "$HOME/.local/state/ava/backup.log" 2>&1
```

Publish only completed sets to a remote server, sending the completion marker
after the data:

```bash
#!/bin/bash
# remote-backup.sh - Backup to remote server
set -euo pipefail
umask 077
BACKUP_DIR="${BACKUP_DIR:-/backups/ai-voice-agent}"
export BACKUP_DIR

REMOTE_HOST="backup-server.example.com"
REMOTE_USER="backup"
REMOTE_PATH="/backups/ai-voice-agent"

./backup.sh
for set_dir in "$BACKUP_DIR"/backup_*; do
  [ -f "$set_dir/COMPLETE" ] || continue
  rsync -avz --exclude COMPLETE "$set_dir" "$REMOTE_USER@$REMOTE_HOST:$REMOTE_PATH/"
  rsync -avz "$set_dir/COMPLETE" "$REMOTE_USER@$REMOTE_HOST:$REMOTE_PATH/$(basename "$set_dir")/"
done
```

The same publication order applies to object storage:

```bash
#!/bin/bash
# s3-backup.sh - Backup to AWS S3
set -euo pipefail
umask 077
BACKUP_DIR="${BACKUP_DIR:-/backups/ai-voice-agent}"
export BACKUP_DIR

BUCKET="s3://my-company-backups/ai-voice-agent"

./backup.sh
for set_dir in "$BACKUP_DIR"/backup_*; do
  [ -f "$set_dir/COMPLETE" ] || continue
  aws s3 sync "$set_dir/" "$BUCKET/$(basename "$set_dir")/" --exclude COMPLETE --storage-class STANDARD_IA
  aws s3 cp "$set_dir/COMPLETE" "$BUCKET/$(basename "$set_dir")/COMPLETE" --storage-class STANDARD_IA
done
```

Restore only a verified completed set while every database writer is stopped.
The procedure moves the current configuration, Compose files, databases and
SQLite sidecars into a private recovery directory before installing the backup.

```bash
set -euo pipefail
umask 077
LATEST_BACKUP="/private/backup/verified-set"
if [ ! -f "$LATEST_BACKUP/COMPLETE" ]; then
  echo "Refusing incomplete backup set" >&2
  exit 1
fi
for file in .env config/ai-agent.yaml operator/agents.db call_history.db; do
  test -f "$LATEST_BACKUP/$file" || { echo "Missing backup file: $file" >&2; exit 1; }
done
test -f "$LATEST_BACKUP/docker-compose.yml" || { echo "Missing Compose backup" >&2; exit 1; }
restore_identity=$(id -u)
if [ "$restore_identity" -eq 0 ]; then
  : "${RESTORE_UID:?Set the verified numeric service UID before a root restore}"
  : "${RESTORE_GID:?Set the verified numeric service GID before a root restore}"
fi
restore_file() {
  if [ "$restore_identity" -eq 0 ]; then
    install -o "$RESTORE_UID" -g "$RESTORE_GID" -m 600 "$@"
  else
    install -m 600 "$@"
  fi
}
RECOVERY_PATH=$(mktemp -d ./restore-before-XXXXXX)
mkdir -p "$RECOVERY_PATH/config" "$RECOVERY_PATH/data/operator"
for file in .env config/ai-agent.yaml config/ai-agent.local.yaml docker-compose*.yml; do
  if [ -e "$file" ] || [ -L "$file" ]; then
    mv "$file" "$RECOVERY_PATH/$file"
  fi
done
for database in data/operator/agents.db data/call_history.db; do
  for suffix in "" -wal -shm; do
    if [ -e "$database$suffix" ] || [ -L "$database$suffix" ]; then
      mv "$database$suffix" "$RECOVERY_PATH/$database$suffix"
    fi
  done
done
restore_file "$LATEST_BACKUP/.env" .env
restore_file "$LATEST_BACKUP/config/ai-agent.yaml" config/ai-agent.yaml
if [ -f "$LATEST_BACKUP/config/ai-agent.local.yaml" ]; then
  restore_file "$LATEST_BACKUP/config/ai-agent.local.yaml" config/ai-agent.local.yaml
fi
for file in "$LATEST_BACKUP"/docker-compose*.yml; do
  restore_file "$file" .
done
mkdir -p data/operator
restore_file "$LATEST_BACKUP/operator/agents.db" data/operator/agents.db
restore_file "$LATEST_BACKUP/call_history.db" data/call_history.db
if [ "$restore_identity" -eq 0 ]; then
  chown "$RESTORE_UID:$RESTORE_GID" config data data/operator
fi
```

Before service startup, run SQLite `PRAGMA quick_check` on each restored
database, verify expected records, and confirm that the service account can open
the stores while their database, WAL and SHM files remain owner-only.
