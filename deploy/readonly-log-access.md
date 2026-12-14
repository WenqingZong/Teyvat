# 只读日志访问（Osaka / Tokyo）

Osaka 和 Tokyo 各有一个受限的 `readonly` SSH 账户，用于查看服务日志。这个账户没有交互式 shell，不能写文件、转发端口或传输文件；所有 SSH 命令都交给受限脚本处理。

## 可用命令

日志位于 `/var/log/Teyvat`，一个服务名对应一个 `<service>.log`（命令里不带 `.log`）。当前两台机器上的服务名都是 `market_data_provider` 和 `dummy_strategy`。

| 请求 | 效果 |
|---|---|
| `list` | 列出可读的日志服务名 |
| `<service>` | 查看该日志最后 500 行 |
| `<service> tail -n <N>` | 查看最后 N 行，N 为 1–5000 |
| `<service> tail -f` | 持续跟踪 |

脚本会校验服务名、日志文件是否存在、是否为符号链接和是否可读；其他请求一律拒绝。

## 访问方式

在配置了 `Osaka`、`Tokyo` SSH 别名的机器上，例如：

```bash
ssh -F ~/.ssh/config Tokyo list
ssh -F ~/.ssh/config Tokyo market_data_provider
ssh -F ~/.ssh/config Tokyo 'market_data_provider tail -n 100'
ssh -F ~/.ssh/config Tokyo 'market_data_provider tail -f'
```

默认返回 500 行，历史最多 5000 行。`tail -f` 用 Ctrl+C 退出。

readonly 账户不能在远端执行 `grep`、`less` 等命令，但 SSH 输出可以在本机继续处理：

```bash
ssh -F ~/.ssh/config Tokyo market_data_provider | grep -i error
ssh -F ~/.ssh/config Tokyo market_data_provider | less
ssh -F ~/.ssh/config Tokyo 'market_data_provider tail -n 5000' > ./market_data_provider.log
ssh -F ~/.ssh/config Tokyo 'market_data_provider tail -f' | tee -a ./market_data_provider.log
```

列出所有服务并逐个读取：

```bash
ssh -F ~/.ssh/config Tokyo list | while read -r service; do
    printf '===== %s =====\n' "$service"
    ssh -F ~/.ssh/config Tokyo "$service"
done
```

## 权限边界

| 能力 | 是否允许 |
|---|---|
| 列出日志、读取最近 1–5000 行、实时跟踪 | 允许 |
| 在本机过滤或保存 SSH 输出 | 允许 |
| 交互式 shell、其他系统命令 | 禁止 |
| SCP / SFTP、端口转发 | 禁止 |
| 修改或删除服务器文件 | 禁止 |

SSH 仅允许公钥认证，TTY、转发和用户 rc 文件均关闭。`authorized_keys` 里的 `restrict` 选项进一步限制转发和 PTY。

## 主机端配置

维护时保持以下状态：

- `/var/log/Teyvat`：`root:readonly`，权限 `2750`，setgid，新文件继承 `readonly` 组；
- `/var/log/Teyvat/*.log`：`root:readonly`，权限 `640`；
- `readonly` 是系统用户，家目录 `/home/readonly`，shell 为 `/bin/sh`，SSH 登录后由 `ForceCommand` 接管；
- `/usr/local/sbin/read-program-log`：`root:root`，权限 `755`，实现上面的命令白名单；
- `/etc/ssh/sshd_config.d/99-readonly.conf` 为 `Match User readonly` 设置 `ForceCommand`、`AuthenticationMethods publickey`、`DisableForwarding yes`、`PermitTTY no`、`PermitUserRC no` 等，随后 `Match all` 结束匹配；
- `/home/readonly/.ssh/authorized_keys`：`readonly:readonly`，权限 `600`，公钥前带 `restrict`。

日志文件对 `readonly` 组只读，写日志的进程需要自身有写权限。如果 `list` 能列出服务但日志为空，先确认服务在运行且写的是 `/var/log/Teyvat` 下的对应文件。

公钥认证失败时，先检查严格模式要求的属主：

```bash
chown readonly:readonly /home/readonly
chown -R readonly:readonly /home/readonly/.ssh
chmod 700 /home/readonly/.ssh
chmod 600 /home/readonly/.ssh/authorized_keys
```

修改 sshd 配置后先检查再重载：

```bash
/usr/sbin/sshd -t
systemctl reload ssh
```
