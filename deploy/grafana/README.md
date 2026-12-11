# Grafana（RedmiBook）

Grafana 运行在 RedmiBook 的 `127.0.0.1:3000`，由 systemd 的 `grafana-server` 管理。

已配置为**无需登录的只读访问**：打开看板不需要登录，也不能修改。数据源和看板都在 Grafana 里手动维护；仓库不保存部署脚本、数据源或看板文件。
