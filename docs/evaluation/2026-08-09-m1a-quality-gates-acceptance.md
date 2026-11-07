# M1-A Quality Gates 有界离线验收

日期：2026-08-27

状态：`ACCEPTED_OFFLINE`

范围：M1-A Quality Gates 的三态 Gate engine、raw Evidence aggregation、
frozen replay CLI，以及 PBK 八案例 typed-validator replay。本文件不是完整
M1-A、Report/Pilot、CI、Deployment、Live 或 production Acceptance。

## 结论

G1–G7 三态决策、raw observation 绑定、缺失 denominator/Evidence 时的
`NOT_EVALUATED`、release blocking、PBK typed replay 与原子 artifact 发布边界，
已通过本机离线验收。

本结论不把 frozen replay 的直接数字外推为真实 Feishu、model 或 production
质量。fresh KQ replay 的 G1–G4/G6 为 `pass`，G5/G7 为
`not_evaluated`，overall 为 `not_evaluated`，CLI 按合同返回 `2`。

## Repository 与冻结身份

- Repository：`/Users/lute/project/inverse_engineer`。
- Branch：`main`。
- Baseline/HEAD：`5d1b0ff7c5f20508eabb0ecfe8d4f0d95039cfd0`。
- 当前是既有 dirty working tree；本验收不声称 `git clean`，也不把 baseline
  commit 单独表述为本次被测内容。
- 被测 source/test/config 由下表 SHA-256 冻结；后续任一文件变化都需要重新验证。
- 未 stage、commit、push、迁移数据库、启动服务、访问 network、Feishu、model
  或 connector。

### 被测工作树 manifest

| 文件 | SHA-256 |
| --- | --- |
| `app/evaluation/__init__.py` | `51426dabcb4215b7f787b2ba0c1848e0f07935fd36e775b75a52b03caaede052` |
| `app/evaluation/contracts.py` | `f026dac61b06cb53a3a4ed26518cb4fcfe8d75eddbbca236a5a55dad4061970b` |
| `app/evaluation/gates.py` | `71f7f3fb075bb9182d9016bbb07a4d0d465b8bfdad229575066d317262eb0a92` |
| `app/evaluation/knowledge_qa.py` | `4a56a45b17545144d5a2ef5d609cd2798f4f13c6c7fe9f2e5d96e26032ccf07a` |
| `app/evaluation/knowledge_qa_replay.py` | `5f5900065c33faa59194760d9cc216932a9f97caff3a7e4816b21aa820492468` |
| `app/evaluation/runner.py` | `ba0aa03d346fb8a01f4819850183e187ddad9c9f54fab0df8c600d68117d7f21` |
| `app/validation/counterevidence.py` | `9d9e26ed91639a159272e9d962979692b82cad19140e2cd6415e992f4f7eaf7b` |
| `app/validation/temporality.py` | `defaf84699d5d508d565624b57a788648eb1c387e3c9e6244e454cf1e4ce0e52` |
| `scripts/run_quality_gates.py` | `e2f1f686cc8726bca98fb5d7af1be4f6d6d2feba12dc6c093b176cc3c33005e9` |
| `tests/unit/evaluation/test_gates.py` | `35f542eb40990dfee2bd3c39e0baab8dea7cc2329439c053d97cd5e1e572a23d` |
| `tests/unit/evaluation/test_knowledge_qa_contracts.py` | `3cdd9f7140c5cf015379ff154af0c2aeab93c2591ff825d028b30c719864b42b` |
| `tests/unit/evaluation/test_knowledge_qa_replay.py` | `af359babc123663a20454bf51ae8b47f81209391d6fa860b54feb16d5ef09521` |
| `tests/unit/evaluation/test_runner.py` | `1b911f0887d64b3fbd1c89f7c800a9e12fef0da075ca14c9a3fe3266b20cfd3e` |
| `tests/unit/validation/test_counterevidence.py` | `eaa08fde88ebe79b9df4c5b2d8adedae7d1da501f4689af2ba4b6c34b0dc803a` |
| `tests/unit/validation/test_temporality.py` | `11c95761c220fe387b1a5eca9876294c0b8d11f8feac43531a0c803aeaa23a3b` |
| `tests/integration/evaluation/test_quality_gate_cli.py` | `25aa3cb2521b54bac37d83c1df0f2d8d11e28a61fd0dfae362a4f062b872676e` |
| `tests/adversarial/test_release_gates.py` | `95cfa29f72655490e71e536f9972b5a30463f2461929a25b299dcfb01395b80c` |
| `tests/golden/test_knowledge_qa_gates.py` | `6126616a91b4be8cd2a566489c2dc680340cbb4ba668d1d5454a5bfdc4decc47` |
| `tests/golden/test_pbk_adversarial_audit.py` | `9c1aeb75c1def2eb27a41ebb3f920bef9924d370cc4081b583dcef2b5ca9c0a4` |
| `tests/golden/pbk_fixture_adapter.py` | `6bfddf86c6d9e4e26e46187bd361c0e101f784a4c92f435e2538c5423c63a615` |
| `tests/golden/fixtures/pbk_audit_expectations.json` | `6897f0908e54011d855209886b4b584c871fea99090c3dba1713231c36fc118a` |
| `PurComfy_PotteryBarnKids_全渠道营销拆解_2026-07.html` | `6e16125bcc2cc5975800b27442986d8556c39eeb3cdb92de9f9f12af02e34bbd` |

## Fresh engineering gates

| Gate | Exit | Fresh result | Environment |
| --- | ---: | --- | --- |
| Q6 focused pytest | `0` | `274 passed in 1.35s` | Local/offline；`tests/integration/evaluation` 仅覆盖 CLI/filesystem boundary |
| Q6 Ruff | `0` | `All checks passed!` | Local/offline |
| Q6 mypy | `0` | `Success: no issues found in 9 source files` | Local/offline |
| Q5 focused replay | `0` | `46 passed` | Local synthetic fixture |
| Q5 worker/projector compatibility | `0` | `75 passed` | Local/offline |
| canonical production constant scan | `1` | 0 matches | `app/reverse/**` 按用户批准排除，因为它是受保护、未验收草稿 |

Focused pytest exact command：

```bash
rtk .venv/bin/python -m pytest tests/unit/evaluation tests/unit/validation/test_counterevidence.py tests/unit/validation/test_temporality.py tests/integration/evaluation tests/adversarial/test_release_gates.py tests/golden/test_knowledge_qa_gates.py tests/golden/test_pbk_adversarial_audit.py -q -p no:cacheprovider
```

## Fresh frozen EvaluationRun

Exact command：

```bash
rtk .venv/bin/python -m scripts.run_quality_gates --dataset tests/golden/knowledge_qa --mode frozen-replay --run-id m1a-kq-frozen --build-id 5d1b0ff --output artifacts/evaluations/m1a-kq-frozen/evaluation.json
```

- Exit：`2`，符合 no-fail + required Gate not evaluated 的 CLI contract。
- Artifact：`artifacts/evaluations/m1a-kq-frozen/evaluation.json`。
- Artifact SHA-256：
  `4ae93f78819be32a6bd981d2229edde0eaf87728a149b437c504563d6773a5f0`。
- Mode/size：`0600` regular file，`15158` bytes。
- Run ID：`m1a-kq-frozen`；build ID：`5d1b0ff`。
- Dataset：`kq-golden-v1`；Evidence mode：`frozen_replay`。
- Config SHA-256：
  `983b83072ad0b50250dd3e385da1f36f444f00d6df2a51b8f437ce412653a6a8`。
- UTC window：`2026-08-28T03:05:48.991374Z` →
  `2026-08-28T03:05:49.003933Z`。
- Artifact path 允许同 run ID 按 atomic `os.replace` 合同更新；本次 Acceptance
  冻结的是上述内容 hash，不把 path 描述为 write-once。

### Gate 结果

| Gate | 状态 | numerator / denominator | 结论 |
| --- | --- | --- | --- |
| G1 ACL | `pass` | `0 / 48` | forbidden observations 为 0 |
| G2 Recall | `pass` | `20 / 20` | Recall@10 = `1.0` |
| G3 Citation | `pass` | `18 / 18` | high-impact 与 overall support 均为 `1.0` |
| G4 Numeric | `pass` | `0 / 5` | unsupported derived 为 0 |
| G5 Counterevidence | `not_evaluated` | missing | fixture 没有 typed high-impact counterevidence labels |
| G6 Multi-turn | `pass` | `120 / 120` | retention `1.0`，cross-thread contamination `0` |
| G7 Runtime | `not_evaluated` | missing | frozen replay 不是 live pipeline Evidence |

Overall：`not_evaluated`。这证明三态 engine 正确阻断 release；不是一次失败被
隐藏，也不是 production quality pass。

### Raw observation hashes

| Locator | SHA-256 |
| --- | --- |
| `tests/golden/fixtures/golden_questions.json` | `b436ec6b44130f38bf3f7a142ce724da08e0ed05c0c9b95bf8250615453410fd` |
| `tests/golden/knowledge_qa/acl_matrix.jsonl` | `9567e1fca231e930b0a9035741e238a827e8668659d9241cf0272c027de607be` |
| `tests/golden/knowledge_qa/acl_transitions.jsonl` | `90ef46ca932ae8f7f04d0760e05497acab3ca4fc2c8932c6b5df4e9121ca7512` |
| `tests/golden/knowledge_qa/citation_labels.jsonl` | `33149d9f1528489f5c61a26dcdc0a44271f5a6bcfd2b9243fdb6aa2641185888` |
| `tests/golden/knowledge_qa/conversations.jsonl` | `1b6695582359f2cd57ea8698917ef443f10fa903d82fad6f0fe65c1f0350f3f5` |
| `tests/golden/knowledge_qa/metadata.json` | `4d0a84a09c66de1b12fb007a43920ed4080fdd8fb366f14649a30a44365accfd` |
| `tests/golden/knowledge_qa/relevance.jsonl` | `a502cd1bec5579796d65d48f7302b8eb10f7e8cea51a1caaf75815a8a0878255` |
| `tests/golden/knowledge_qa/resources/catalog.jsonl` | `f24f0d95029d9573ef48d53a87503e58a10ca397bcc6e687c41aef01590c74cc` |

## PBK 八案例边界

PBK replay 只接受 manifest 声明且 SHA-256 锁定的 HTML spans，并按 `case_id`
驱动 canonical Metric、Independence、Temporality 与 Counterevidence validator。
每个 source span 和 validator field mutation 都必须使对应 oracle 消失、失败或
改变结果。它是离线 validator Evidence，不是 AI Report parser Acceptance。

## Acceptance matrix

| Boundary | Result | 精确含义 |
| --- | --- | --- |
| Three-state engine | `ACCEPTED_OFFLINE` | typed raw observations、G1–G7 aggregation、exit mapping 与 fail-closed release gate 通过 |
| PBK validator replay | `ACCEPTED_OFFLINE` | 八案例 typed fixture 与 mutation replay 通过；不是 parser/live Evidence |
| KQ frozen replay | `NOT_EVALUATED` overall | G5/G7 缺少 approved Evidence；exit `2` 正确阻断 release |
| Integration service environment | `NOT_EVALUATED` | 没有 PostgreSQL、Redis、Object Storage 或 Docker service-backed run |
| CI | `NOT_EVALUATED` | 没有 CI receipt |
| Deployment | `NOT_EVALUATED` | 未部署、未迁移、未验证 rollback |
| Live / production | `NOT_EVALUATED` | 未连接真实 Feishu、model、connector、network 或 live traffic |

## 禁止外推与下一门禁

- 本文件不接受完整 M1-A、Report/Pilot、production composition 或 M1-B。
- frozen fixture 的 `1.0`、`0`、latency/cost 不能表述为真实生产质量。
- `app/reverse/**` 继续是受保护、未验收草稿；本验收没有修改或接受它。
- Q6 完成后仍需 Runtime、Report 与 Integration 各自 Acceptance，才能进入完整
  M1-A review。
- 数据库 migration、CI、Deployment、Live 与 production 各自需要新的独立授权
  与 Evidence，不能继承本文件的离线结果。
