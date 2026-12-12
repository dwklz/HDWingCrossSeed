# HDWingCrossSeed

扫描本地 `.torrent` 文件，按 `pieces_hash` 到 HDWing 查询同内容种子并下载。脚本只依赖 Python 标准库，无需安装第三方包。

## 特性

- 扫描指定文件夹（可选递归）下的 `.torrent`
- 计算 `pieces_hash = SHA1(info['pieces'])`，按该值去重，避免重复请求
- 按 HDWing API 规范批量查询，兼容 `data` 与 `data.DATA` 两种响应结构
- 查询与下载使用两条**独立**的自适应限速队列
- HTTP 429 独立退避重试；下载出错等待 30 秒；连续 5 次错误后熔断
- 下载后重新校验 `pieces_hash`，防止错下
- 输出 CSV 报告与未下载链接清单
- 提供 `--show-hash` / `--probe` 诊断模式

## 环境要求

- Python 3.9+
- 仅使用标准库

## 快速开始

```bash
export HDWING_PASSKEY='你的passkey'

python hdwing_crossseed.py \
  -i /path/to/torrents \
  -o /path/to/output
```

Windows 示例：

```bat
set HDWING_PASSKEY=你的passkey

python hdwing_crossseed.py ^
  -i C:\torrents ^
  -o C:\output
```

也可以用 `--passkey` 直接传入：

```bash
python hdwing_crossseed.py -i ./torrents -o ./output --passkey '你的passkey'
```

## 输出文件

| 文件 | 说明 |
|---|---|
| `<output-dir>/*.torrent` | 下载成功并校验通过的 HDWing 种子 |
| `<output-dir>/hdwing_report.csv` | 每个源种子的处理结果 |
| `<output-dir>/manual_downloads.txt` | 未自动下载的种子链接，供手动下载 |

CSV 主要字段：`source`、`source_name`、`info_hash`、`pieces_hash`、`status`、`torrent_id`、`download_url`、`output`、`error`、`source_count`、`source_names`。

## 常用参数

### 基础

| 参数 | 默认值 | 说明 |
|---|---:|---|
| `-i, --input-dir` | — | 源 `.torrent` 文件夹 |
| `-o, --output-dir` | — | 匹配种子输出文件夹 |
| `--passkey` | 环境变量 `HDWING_PASSKEY` | HDWing passkey |
| `--api-url` | `https://api.hdwing.org/v1/comp/pieces-hash` | API 地址 |
| `--report` | `<output-dir>/hdwing_report.csv` | CSV 报告路径 |
| `--batch-size` | `50` | 每次查询携带的 hash 数量 |
| `--dry-run` | 关闭 | 只查询不下载 |
| `--overwrite` | 关闭 | 覆盖已存在的输出文件 |
| `--recursive` | 关闭 | 递归扫描子目录 |
| `--limit` | `0` | 最多处理多少个种子；0 表示不限 |

### 查询限速

| 参数 | 默认值 | 说明 |
|---|---:|---|
| `--query-workers` | `1` | 查询并发数 |
| `--query-rate` | `0.5` | 查询初始速率 req/s |
| `--query-min-rate` | `0.1` | 查询最低速率 req/s |
| `--query-max-rate` | `4` | 查询最高速率 req/s |
| `--rate-retries` | `8` | HTTP 429 额外重试次数 |
| `--rate-backoff` | `15` | HTTP 429 退避基数（秒） |
| `--rate-max-wait` | `300` | HTTP 429 单次最长等待（秒） |

### 下载限速与熔断

| 参数 | 默认值 | 说明 |
|---|---:|---|
| `--download-workers` | `1` | 下载并发数 |
| `--download-rate` | `1` | 下载初始速率 req/s |
| `--download-quota` | `20` | 滑动窗口内最多下载次数；0 表示不启用 |
| `--download-quota-window` | `60` | 配额窗口（秒） |
| `--download-error-wait` | `30` | 下载出错后等待秒数 |
| `--download-max-consecutive-errors` | `5` | 连续错误达到该值后取消后续下载 |
| `--download-rate-retries` | `0` | HTTP 层下载重试次数；0 表示交给外层统一等待 |

### 续跑

```bash
python hdwing_crossseed.py \
  -i ./torrents \
  -o ./output \
  --resume-report ./output/hdwing_report.csv
```

只会重试 `query_error` / `download_failed`，跳过已成功和已确认无匹配的 hash。**仅在确认报告可信时使用**；如果怀疑旧报告的 `no_match` 是误判，请删除旧报告并全量重跑。

## 诊断模式

离线打印某个种子的各种候选 hash：

```bash
python hdwing_crossseed.py --show-hash ./one.torrent
```

逐个候选 hash 查询 API，并打印完整原始响应：

```bash
python hdwing_crossseed.py --probe ./one.torrent
```

命中口径若不是 `sha1_pieces(标准/当前)`，请把输出发给维护者以便调整。

## 限速设计

- **查询队列**与**下载队列**各自维护令牌桶、并发数、退避与统计，互不影响。
- 两者都采用 AIMD：正常缓慢提速，遇到 429/5xx/限速文案乘性降速。
- 站内下载额外有一层滑动窗口配额（默认 20 次/60 秒）。
- 下载出错等待 30 秒；连续 5 次错误后熔断，剩余种子写入 `manual_downloads.txt`。

## API 说明

脚本发送的请求与官方规范一致：

```bash
curl -s -H "Authorization: Bearer $PASSKEY" -H 'Content-Type: application/json' \
  -d '{"pieces_hash":["PIECES_HASH"],"return_download_url":true}' \
  https://api.hdwing.org/v1/comp/pieces-hash
```

注意：实际接口返回结构为：

```json
{
  "ret": 0,
  "msg": "torrent.querybypieceshash",
  "data": {
    "PIECES_HASH": {
      "torrent_id": 123,
      "download_url": "https://hdwing.org/download.php?hash=..."
    }
  }
}
```

脚本同时兼容论坛示例中的 `data.DATA` 写法。

## 注意事项

- 请遵守站点规则，不要盲目提高并发和速率。
- passkey 不会被打印，也不会写入报告。
- `manual_downloads.txt` 中的链接可能需要登录态才能下载。
- 下载得到的种子会二次校验 `pieces_hash`，不一致则不会落盘。
