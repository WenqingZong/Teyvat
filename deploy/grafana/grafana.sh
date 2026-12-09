#!/usr/bin/env bash
# Deploy / redeploy / remove Grafana on RedmiBook, with the ClickHouse datasource and the Celestia
# dashboard provisioned from this repository.
#
#   deploy/grafana/grafana.sh install      install and (re)deploy; keeps the admin password
#   deploy/grafana/grafana.sh uninstall    remove Grafana, its data and the files this script added
#
# Add --yes to skip the uninstall confirmation. Run as your normal user from anywhere; sudo is
# used where needed. The ClickHouse readonly user's password is read from
# ~/.clickhouse-client/readonly.password (or CLICKHOUSE_READONLY_PASSWORD, or a prompt).

readonly SERVICE=grafana
readonly CONFIG_DIRECTORY=/etc/grafana
readonly CONFIG_FILE=$CONFIG_DIRECTORY/grafana.ini
readonly PROVISIONING_DIRECTORY=$CONFIG_DIRECTORY/provisioning
readonly DASHBOARD_DIRECTORY=/var/lib/grafana/dashboards/phanes
readonly DASHBOARD_FILE=$DASHBOARD_DIRECTORY/phanes.json
readonly ADMIN_PASSWORD_FILE=$CONFIG_DIRECTORY/admin.password
readonly GRAFANA_HOMEPATH=/usr/share/grafana
readonly GRAFANA_URL=http://127.0.0.1:3000
readonly PUBLIC_URL=https://celestia.wenqing.dev/
readonly CLICKHOUSE_PASSWORD_FILE=${CLICKHOUSE_PASSWORD_FILE:-$HOME/.clickhouse-client/readonly.password}
SCRIPT_DIRECTORY=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source "$SCRIPT_DIRECTORY/../common.sh"

install_service() {
    for tool in curl gpg openssl; do
        command -v "$tool" >/dev/null || die "$tool is required but not installed"
    done
    install_repository
    install_package
    install_config
    install_provisioning
    install_plugin
    restart_and_wait
    reset_admin_password
    log "Grafana is healthy on $GRAFANA_URL"
    log "public URL: $PUBLIC_URL (Cloudflare Tunnel and Access are configured in the Cloudflare dashboard)"
    log "admin user: admin, password in $ADMIN_PASSWORD_FILE"
    if [[ -f $CLICKHOUSE_PASSWORD_FILE ]]; then
        warn "delete $CLICKHOUSE_PASSWORD_FILE now that Grafana stores the datasource password"
    fi
}

install_repository() {
    if [[ -f /etc/apt/sources.list.d/grafana.list ]]; then
        return
    fi
    log "adding the Grafana apt repository"
    sudo install -d -m 755 /etc/apt/keyrings
    curl -fsSL https://apt.grafana.com/gpg.key | gpg --dearmor \
        | sudo tee /etc/apt/keyrings/grafana.gpg >/dev/null
    echo "deb [signed-by=/etc/apt/keyrings/grafana.gpg] https://apt.grafana.com stable main" \
        | sudo tee /etc/apt/sources.list.d/grafana.list >/dev/null
    sudo apt-get update
}

install_package() {
    command -v grafana >/dev/null || {
        log "installing Grafana"
        sudo apt-get install -y grafana
        sudo apt-mark hold grafana
    }
}

install_config() {
    log "writing $CONFIG_FILE"
    sudo install -d -m 755 "$CONFIG_DIRECTORY"
    sudo install -m 640 -o root -g grafana \
        "$REPOSITORY_ROOT/deploy/grafana/grafana.ini" "$CONFIG_FILE"
}

install_provisioning() {
    log "installing the ClickHouse datasource and Celestia dashboard"
    local password
    password=$(read_clickhouse_password)
    sudo install -d -m 755 "$PROVISIONING_DIRECTORY/datasources" "$PROVISIONING_DIRECTORY/dashboards"
    sudo install -d -m 755 "$DASHBOARD_DIRECTORY"
    sed "s|<ClickHouse readonly password>|$password|" \
        "$REPOSITORY_ROOT/deploy/grafana/provisioning/datasources/clickhouse.yaml" \
        | sudo tee "$PROVISIONING_DIRECTORY/datasources/clickhouse.yaml" >/dev/null
    sudo chown root:grafana "$PROVISIONING_DIRECTORY/datasources/clickhouse.yaml"
    sudo chmod 640 "$PROVISIONING_DIRECTORY/datasources/clickhouse.yaml"
    sudo install -m 640 -o root -g grafana \
        "$REPOSITORY_ROOT/deploy/grafana/provisioning/dashboards/phanes.yaml" \
        "$PROVISIONING_DIRECTORY/dashboards/phanes.yaml"
    sudo install -m 644 -o root -g grafana \
        "$REPOSITORY_ROOT/deploy/grafana/dashboards/phanes.json" \
        "$DASHBOARD_FILE"
    sudo chown grafana:grafana "$DASHBOARD_DIRECTORY"
}

read_clickhouse_password() {
    local password=${CLICKHOUSE_READONLY_PASSWORD:-}
    if [[ -z $password && -f $CLICKHOUSE_PASSWORD_FILE ]]; then
        password=$(<"$CLICKHOUSE_PASSWORD_FILE")
    fi
    if [[ -z $password ]]; then
        read -r -s -p "ClickHouse password for user readonly: " password
        printf '\n' >&2
    fi
    [[ -n $password ]] || die "no ClickHouse password for user readonly"
    printf '%s' "$password"
}

install_plugin() {
    if sudo grafana cli --homepath "$GRAFANA_HOMEPATH" plugins list \
        | grep -q grafana-clickhouse-datasource; then
        return
    fi
    log "installing the ClickHouse plugin"
    sudo grafana cli --homepath "$GRAFANA_HOMEPATH" plugins install grafana-clickhouse-datasource
}

restart_and_wait() {
    log "starting Grafana"
    sudo systemctl enable grafana-server
    sudo systemctl restart grafana-server
    for _ in $(seq 15); do
        if curl -fsS "$GRAFANA_URL/api/health" >/dev/null 2>&1; then
            return
        fi
        sleep 1
    done
    sudo systemctl status grafana-server --no-pager || true
    die "Grafana did not become healthy; see: journalctl -u grafana-server -e"
}

reset_admin_password() {
    local password
    if sudo test -f "$ADMIN_PASSWORD_FILE"; then
        password=$(sudo cat "$ADMIN_PASSWORD_FILE")
    else
        log "generating the Grafana admin password"
        password=$(openssl rand -hex 16)
        printf '%s' "$password" | sudo tee "$ADMIN_PASSWORD_FILE" >/dev/null
        sudo chmod 600 "$ADMIN_PASSWORD_FILE"
    fi
    sudo grafana cli --homepath "$GRAFANA_HOMEPATH" admin reset-admin-password "$password" >/dev/null
}

uninstall_service() {
    warn "this deletes the Grafana package, /etc/grafana (admin password), /var/lib/grafana (dashboards"
    warn "and the sqlite database), and the apt repository files added by this script."
    warn "The Cloudflare Tunnel and Access application are left untouched."
    confirm "continue?" || die "aborted"
    sudo systemctl disable --now grafana-server >/dev/null 2>&1 || true
    sudo apt-mark unhold grafana >/dev/null 2>&1 || true
    sudo apt-get purge -y grafana
    sudo rm -rf "$CONFIG_DIRECTORY" /var/lib/grafana
    sudo rm -f /etc/apt/sources.list.d/grafana.list /etc/apt/keyrings/grafana.gpg
    log "Grafana removed"
}

dispatch "your normal user" "$@"
