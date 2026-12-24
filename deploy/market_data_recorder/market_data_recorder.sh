#!/usr/bin/env bash
# Deploy / redeploy / remove the market data recorder on the trading host, beside the market data provider.
#
#   deploy/market_data_recorder/market_data_recorder.sh install      build and (re)deploy; keeps the existing config,
#                                                        but copies [gnosis_client] and [celestia_client]
#                                                        from the provider's again
#   deploy/market_data_recorder/market_data_recorder.sh uninstall    remove everything the strategy put on this machine
#   deploy/market_data_recorder/market_data_recorder.sh reinstall    uninstall, then install (config back to the example)
#
# Add --yes to skip the confirmation prompt of uninstall / reinstall.
# Run as the market data provider's user, from anywhere; sudo is used where needed.

readonly SERVICE=market_data_recorder
readonly BINARY=/usr/local/bin/market_data_recorder
readonly CONFIG_DIRECTORY=/etc/market_data_recorder
readonly CONFIG_FILE=$CONFIG_DIRECTORY/strategy.toml
# Holds the ClickHouse connection; installed from irminsul.example.toml and filled in by hand.
readonly IRMINSUL_CONFIG_FILE=$CONFIG_DIRECTORY/irminsul.toml
# How long the strategy must stay up after a restart to count as started.
readonly STARTUP_CHECK_SECONDS=5
# Holds this machine's Gnosis and Celestia client keys, shared by every process on the machine.
readonly PROVIDER_CONFIG_FILE=/etc/market_data_provider/market_data_provider.toml
readonly TOML_KEY_LINE='^[a-z_]+[[:space:]]*='
source "$(dirname "${BASH_SOURCE[0]}")/../common.sh"

install_service() {
    install_binary_and_config strategy.example.toml
    [[ -f $IRMINSUL_CONFIG_FILE ]] || install -m 600 "deploy/$SERVICE/irminsul.example.toml" "$IRMINSUL_CONFIG_FILE"
    copy_client_tables
    install_unit
    restart_service
    check_running
}

# Replaces the header and the `key = value` lines of the strategy config's [gnosis_client] and
# [celestia_client] tables with the provider's; comments and blank lines stay where they are. Done on
# every install, so the strategy picks up the keys of a reinstalled provider. The keys only pass
# through bash builtins and variables, never a command line or another file.
copy_client_tables() {
    [[ -f $PROVIDER_CONFIG_FILE ]] \
        || die "install the market data provider first: $PROVIDER_CONFIG_FILE holds this machine's client keys"
    local table provider_table line in_table strategy_lines=()
    for table in gnosis_client celestia_client; do
        provider_table=$(print_toml_table "$table" <"$PROVIDER_CONFIG_FILE")
        [[ -n $provider_table ]] || die "$PROVIDER_CONFIG_FILE has no [$table] table"
        [[ $provider_table != *"<"* ]] || die "fill in [$table] of $PROVIDER_CONFIG_FILE first"
        strategy_lines=()
        in_table=false
        while IFS= read -r line; do
            if [[ $line == "[$table]" ]]; then
                in_table=true
                strategy_lines+=("$provider_table")
            elif [[ $line == "["* ]]; then
                in_table=false
                strategy_lines+=("$line")
            elif [[ $in_table == false || ! $line =~ $TOML_KEY_LINE ]]; then
                strategy_lines+=("$line")
            fi
        done <"$CONFIG_FILE"
        log "copying [$table] from $PROVIDER_CONFIG_FILE"
        printf '%s\n' "${strategy_lines[@]}" >"$CONFIG_FILE"
    done
}

# Prints the header and the `key = value` lines of the named table of the TOML on stdin.
print_toml_table() {
    local table=$1 line in_table=false
    while IFS= read -r line; do
        if [[ $line == "[$table]" ]]; then
            in_table=true
            printf '%s\n' "$line"
        elif [[ $line == "["* ]]; then
            in_table=false
        elif [[ $in_table == true && $line =~ $TOML_KEY_LINE ]]; then
            printf '%s\n' "$line"
        fi
    done
}

# The strategy counts as started if it is still running a few seconds later, past loading the config
# and binding its HTTP API, which is where a bad config or a taken http_port stops it.
check_running() {
    sleep "$STARTUP_CHECK_SECONDS"
    if systemctl is-active --quiet "$SERVICE"; then
        log "$SERVICE is running; recorder logs: journalctl --namespace=$SERVICE -u $SERVICE -f"
        return 0
    fi
    sudo systemctl status "$SERVICE" --no-pager || true
    die "$SERVICE is not running; see: journalctl --namespace=$SERVICE -u $SERVICE -e"
}

uninstall_service() {
    warn "this deletes $CONFIG_DIRECTORY (config), $BINARY, $UNIT_FILE and the $SERVICE journal logs."
    confirm "continue?" || die "aborted"
    remove_service "$CONFIG_DIRECTORY"
    log "$SERVICE removed (its rings under /dev/shm/market_data_provider/$SERVICE belong to the provider and stay)"
}

dispatch "the market data provider's user" "$@"
