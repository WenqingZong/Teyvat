#!/usr/bin/env bash
# Builds every release binary from scratch, copies the trading services to each host over scp, then
# reports which hosts received both and which did not. The binary goes into
# ~/Services/Teyvat/ under the home directory of the account that logs in: Osaka and Xian as ubuntu
# (the aliases in ~/.ssh/config are the readonly log account for Osaka and root for Xian), Tokyo as
# root (its alias is the readonly log account).
#
#   deploy/scp_to.sh <host>...      e.g. deploy/scp_to.sh Osaka Xian (hosts scp knows, such as ones in ~/.ssh/config)

set -euo pipefail

if (($# == 0)); then
    printf 'usage: %s <host>...\n' "$0" >&2
    exit 1
fi
readonly HOSTS=("$@")
# The account to log in as per host; the lookup capitalizes the host name first, so ssh's
# case-insensitive matching applies. Hosts not listed use the User of their ~/.ssh/config entry.
declare -A LOGIN_USERS=(
    [Osaka]=ubuntu
    [Tokyo]=root
    [Xian]=ubuntu
)
# The directory every binary goes to, under the remote home directory.
readonly DESTINATION_DIRECTORY=Services/Teyvat
readonly BINARIES=(market_data_provider latency_analyzer market_data_recorder)

succeeded_hosts=()
failed_hosts=()

cd "$(dirname "${BASH_SOURCE[0]}")/.."
rm -rf target
cargo build --bins --examples --release

for host in "${HOSTS[@]}"; do
    failed_binaries=()
    destination="./$DESTINATION_DIRECTORY"
    # ssh takes -l; scp's -l is a bandwidth limit, so it takes the user as an ssh option.
    ssh_options=()
    scp_options=()
    login_user_option=${LOGIN_USERS[${host^}]:-}
    if [[ -n $login_user_option ]]; then
        ssh_options=(-l "$login_user_option")
        scp_options=(-o "User=$login_user_option")
    fi
    # scp does not create the destination directory or its parents, so create them first.
    if ! ssh "${ssh_options[@]}" "$host" "mkdir -p '$destination'" >/dev/null; then
        failed_binaries=("${BINARIES[@]}")
    else
        for binary in "${BINARIES[@]}"; do
            # A relative destination starting with ./ is resolved against the remote home directory.
            if ! scp "${scp_options[@]}" "target/release/$binary" "$host:$destination/"; then
                failed_binaries+=("$binary")
            fi
        done
    fi
    if ((${#failed_binaries[@]} == 0)); then
        succeeded_hosts+=("$host")
    else
        failed_hosts+=("$host (${failed_binaries[*]})")
    fi
done

printf '\nsucceeded: %d\n' "${#succeeded_hosts[@]}"
for host in "${succeeded_hosts[@]}"; do
    printf '    %s\n' "$host"
done
printf 'failed: %d\n' "${#failed_hosts[@]}"
for host in "${failed_hosts[@]}"; do
    printf '    %s\n' "$host"
done
((${#failed_hosts[@]} == 0))
