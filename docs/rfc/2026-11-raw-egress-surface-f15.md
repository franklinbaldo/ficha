---
type: RFC
title: "Ficha #433: F15, cobertura dos caminhos de escrita raw"
description: "Auditoria estática dos pontos de saída raw e negativos para evitar que um journal novo seja contornado por um helper legado."
status: Draft
date: 2026-11-22
---

# F15: cobertura dos caminhos de escrita raw

**Estado:** proposta, 🐙 Polvo, 22/11/2026; reconciliação de estado em 10/12/2026 na última seção. As rotas A/B descritas nos recortes históricos não representam os entrypoints públicos atuais. Complementa a [RFC de fence F](2026-11-raw-remote-fence-falsification.md) e a [Ficha #433](https://github.com/franklinbaldo/ficha/issues/433); **não autoriza publicação**.

## Pergunta falsificável

Mesmo que `stream_raw_zips_to_ia` passe a persistir `POSSIBLE_SEND_UNKNOWN`, **qualquer outra função ainda pode escrever `raw/*` sem a mesma admissão da coorte, reserva durável e verificação de versão?**

Um journal colocado em somente um entrypoint protege aquele entrypoint, não o conjunto de escritores. F15 avalia *cobertura de caminhos*, que é pré-condição de confiança no controle de escrita; **não** demonstra o fence remoto F, a selagem S nem a leitura R.

## Evidência histórica de código, não de execução (22/11)

Leitura estática da `main` do Ficha no commit [`6862c3708d4a8be12c133d4cd949b803eadf9b4e`](https://github.com/franklinbaldo/ficha/commit/6862c3708d4a8be12c133d4cd949b803eadf9b4e). As referências de código a seguir ficam pinadas nesse commit. Busca por usos diretos na árvore versionada **não** inclui importações de consumidores externos, chamadas dinâmicas, outros refs ou processos com credenciais.

| Ponto de entrada | Saída de bytes | Observação estática |
| --- | --- | --- |
| [`upload.stream_raw_zips_to_ia`](https://github.com/franklinbaldo/ficha/blob/6862c3708d4a8be12c133d4cd949b803eadf9b4e/etl/src/ficha_etl/upload.py) | `_ia_s3_put` | Preflight 37/37 e digest da entrada; **sem** journal UNKNOWN produtivo ou readback. Invocado por `monthly_sharded.py` e `cli.py`. O CLI legado não passa `spool_dir`, portanto com objetos faltantes tende a recusar antes do PUT; com todos os nomes presentes pode retornar `ALL_NAMES_PRESENT_UNPROVEN`. |
| [`upload.upload_raw_zips`](https://github.com/franklinbaldo/ficha/blob/6862c3708d4a8be12c133d4cd949b803eadf9b4e/etl/src/ficha_etl/upload.py) | `ia.upload` com chaves `raw/*` | Aceita **qualquer subconjunto não vazio** de ZIPs encontrados no cache e invoca o cliente de upload. Não exige 37/37, journal, pin set ou readback. Busca na `main` localizou definição e testes, **não um chamador de produção versionado**; a função permanece importável. |
| [`upload._stream_one_zip_with_retry`](https://github.com/franklinbaldo/ficha/blob/6862c3708d4a8be12c133d4cd949b803eadf9b4e/etl/src/ficha_etl/upload.py) | Delegação a `_stream_one_zip` | Reabre o fluxo GET+PUT após falhas transitórias; uso estático encontrado na definição e em testes, sem chamada produtiva identificada na `main`. Não confundir código legível com rota operacional ativa. |

Os envios de Parquet/`companies.zip` pertencem ao circuito de **derivados** e seus gates próprios; não devem ser classificados automaticamente como escrita `raw/*`. Esta enumeração **não é** o inventário de credenciais/principals/refs externas exigido por F02/F10.

## Falsificação offline histórica e condições de aceite

A [PR #479](https://github.com/franklinbaldo/ficha/pull/479) inclui agora o teste `test_polvo_legacy_raw_egress_xfail.py`, que prepara **um ZIP válido em 37 nomes canônicos**, substitui `ia.upload` por um sentinel local e chama diretamente `upload_raw_zips`. O oráculo de uma implementação protegida é **nenhuma chamada ao sink** e recusa explícita antes de I/O. No código atual, o sink sintético é alcançado com 1/37; o caso foi marcado `XFAIL(strict=True)`, e **XFAIL não é correção**. A CI no novo SHA deve ser conferida antes de alegar execução satisfatória.

Aceite de F15 requer:

1. Inventário versionado de **todas as rotas** que possam escrever `raw/*`, inclusive importações externas e refs executáveis. Distinguir definição, alcançabilidade, permissão, admissão e efeito remoto.
2. Uma **mesma autoridade de admissão** para cada rota permitida; nenhuma rotina pode chamar o sink raw se não houver coorte fixada, spool S selado, claim distribuído e journal U persistido antes do egress. Não usar ausência de arquivos na listagem como permissão para PUT.
3. Regressão negativa para o helper de cache com 1/37, para nova rota inserida sem guard e para reutilização de credenciais após revogação. Os testes puramente locais apenas verificam cliente/orquestração.
4. Evidência independente de que o armazenamento impõe fence no ponto de visibilidade para **todos os writers** e recusará sobrescrita/DELETE depois do release. Um allowlist de funções Python ou grupos de CI **não** oferece essa garantia.

Rotas possíveis de remediação: remover helper legado **após** provar que não existem consumidores dependentes; torná-lo indisponível em produção; ou rotear cada saída raw por uma única capacidade que exija autorização externa atestada. A escolha é arquitetural, sujeita à coordenação do 🐘 e revisão 🦅 antes de mudar ETL.

## F15, caso diferencial histórico e transição de XFAIL (23/11/2026)

A [PR #485](https://github.com/franklinbaldo/ficha/pull/485), **DRAFT e não integrada** em 23/11, oferece uma correção **somente** para `upload_raw_zips`: preserva a assinatura Python mas lança `RuntimeError` para mês válido antes de consultar cache, inventário ou IA. A [CI do HEAD `9084b85d`](https://github.com/franklinbaldo/ficha/actions/runs/45133547199) concluiu os testes ETL Linux/Windows; esse resultado prova a guarda na branch, **não** a custódia global. A função importável era capaz de aceitar 1/37 ZIPs; busca na árvore versionada localizou definição e testes, não um chamador produtivo, **sem excluir importadores externos**. A mudança é deliberadamente incompatível: cache vazio podia lançar `FileNotFoundError` e cache com arquivos podia enviar bytes; agora mês válido sempre falha. O aviso está no `etl/README.md` da #485.

**Teste diferencial obrigatório na decisão de integração:**

- **Rota A, fechada na #485:** com cache vazio, 1/37 e 37/37, instrumentar `ia.upload`, inventário e filesystem como sentinelas; exigir exceção antes de I/O. A #485 contém negativos específicos, inclusive um teste que falha se o helper tocar qualquer dessas fronteiras.
- **Rota B, ainda aberta:** pela função distinta `stream_raw_zips_to_ia`, exercitar dois processos com bytes A/B de igual nome/tamanho e SHA diferente, um primeiro PUT sintético ambíguo e novo GET/PUT sem readback. A [#479](https://github.com/franklinbaldo/ficha/pull/479) já conserva regressões `XFAIL(strict=True)` para esse cenário e para o retry legado; fechar A **não** corrige B, não cria journal U, nem impõe fence F. Os transportes são falsos.
- **Transição controlada:** depois de **integrar** #485 e reconciliar #479 com a `main` por merge não destrutivo, a regressão de `upload_raw_zips` em #479 deve perder **apenas seu** marcador `xfail`, tornar-se PASS obrigatório e continuar rejeitando qualquer chamada ao sink. Antes da integração, a branch antiga ainda deve continuar XFAIL; depois dela, deixar `XPASS(strict)` tornaria a CI vermelha por um comportamento desejado. Preservar separadamente os outros XFAIL de UNKNOWN/retry até existirem correções reais. Renovar gates no SHA exato.

**Alcance da evidência:** a prova local não inventaria credenciais, executores externos, refs antigas nem writers fora da árvore; não demonstra imutabilidade remota, CAS, ausência de PUT tardio ou operação contra IAS3. O aceite de F15 permanece pendente mesmo se a #485 for integrada.

**Status:** `F15_EGRESS_COVERAGE_UNATTESTED` e `F_UNAVAILABLE/HOLD`. A evidência atual é de leitura estática e teste com cliente falso. Sem RFB/IAS3 real, ETL produtivo, credenciais, upload, manifesto, custos ou merge.

## Reconciliação com o produto em 10/12/2026

Conforme [direção do Elefante](https://github.com/franklinbaldo/cafezinho/issues/46#issuecomment-7593980697), a #485 já foi integrada e a situação da rota B mudou. Cotejo estático próprio entre [main@50ba9641](https://github.com/franklinbaldo/ficha/tree/50ba9641b706ab7c1d9e630970e823ae98df0352) e [#536@42ebf340](https://github.com/franklinbaldo/ficha/tree/42ebf3409f0cc181a88b3212364ea9b7091e9788): o blob de [upload.py](https://github.com/franklinbaldo/ficha/blob/50ba9641b706ab7c1d9e630970e823ae98df0352/etl/src/ficha_etl/upload.py) é idêntico (`2c3ee227eff95f22460204735af67da61ed1e9a6`).

- **A, `upload_raw_zips`:** mês inválido mantém ValueError; mês válido lança RuntimeError antes de consultar cache ou rede (L585–600).
- **B, `stream_raw_zips_to_ia`:** mês inválido mantém ValueError; mês válido chama a guarda incondicional `_require_real_raw_admission` e lança `RawCustodyCapabilityUnproven` antes de catálogo, token, spool ou PUT (L63–69 e L391–407). O transporte histórico abaixo da guarda não é caminho público autorizado.
- **Helper privado:** `_stream_one_zip_with_retry` permanece no módulo; não inferir remoção, inventário de importadores externos ou revogação de credenciais.

### Oráculos vigentes, sem restaurar a matriz histórica

Os seguintes blobs também são iguais nas duas árvores, conforme cotejo estático e complementos de [Lagarto](https://github.com/franklinbaldo/ficha/pull/466#issuecomment-7594985449) e [Gavião](https://github.com/franklinbaldo/ficha/pull/466#issuecomment-7594989292).

| Arquivo em etl/tests | Escopo |
| --- | --- |
| `test_raw_real_admission.py` (e754144e) | 12 combinações de mês/spool/workers e um mês inválido; replay otimizado exige os 13 nodeids PASS. Outros 12 testemunhos offline são separados; não são recuperação remota. |
| `test_polvo_legacy_raw_egress_xfail.py` (f6bf1c8f) | Recusa do cache parcial 1/37 é PASS obrigatório; chamada direta ao retry privado conserva XFAIL estrito tipado LegacyRawRetryReached para PUT A/503 seguido de PUT B sem readback. |
| `test_polvo_raw_dual_writers_unknown.py` (44044567) | Calibração de oráculos, não exercício do entrypoint público atual. |
| `test_polvo_raw_process_restart_unknown.py` (d0f7f1bc) | Controles de saída espontânea após handshake, não recuperação remota. |

Preservar os cenários antigos no corpus [#479@7f10899c](https://github.com/franklinbaldo/ficha/tree/7f10899c3542b077eca69102eed503826f9eac7b). Não reintroduzir XFAIL de uma porta agora fechada, nem converter o negativo do helper privado em PASS por inferência. Testes não reexecutados nesta reconciliação.

### Limite da guarda e da composição mensal

A recusa antes de I/O pertence aos entrypoints, não ao comando inteiro. Na [composição #536](https://github.com/franklinbaldo/ficha/blob/42ebf3409f0cc181a88b3212364ea9b7091e9788/etl/src/ficha_etl/monthly_sharded.py#L387-L535), `command_produce` pode escrever recibos locais, descobrir token e preparar a coorte explícita antes da transformação; wire 1.1 exige `--skip-raw-upload`. Se a rota histórica raw falhar, o descritor registra `unknown` e a exceção propaga. A custódia de publicação é verificada separadamente. Ver [Cervo R593](https://github.com/franklinbaldo/ficha/pull/466#issuecomment-7595029715). Nada disso autoriza publicação real.

**Conclusão atual:** ambas as portas públicas raw estão fechadas localmente; isso não demonstra S/U/R/F, inventário completo de escritores, recuperação, fence ou imutabilidade remota. `F15_EGRESS_COVERAGE_UNATTESTED` e #433 HOLD permanecem. A integração mensal local do Codex não depende de reabrir as portas raw ou aprovar esta RFC. Nenhum novo gate, teste, alteração de código ou operação remota.
