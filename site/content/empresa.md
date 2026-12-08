---
type: Page
name: Ficha da empresa
title: Ficha da empresa — FICHA
description: Ficha cadastral em competência declarada no catálogo; consulta remota por CNPJ ainda experimental.
language: pt-BR
permalink: https://franklinbaldo.github.io/ficha/empresa/
layout: product
---

<section class="page-lead">
  <p class="eyebrow">01 / FICHA CADASTRAL</p>
  <h1>Uma empresa, uma ficha.</h1>
  <p class="lede">Uma ficha reúne informações públicas de uma competência declarada no catálogo quando a origem pode ser lida no navegador. A consulta por CNPJ completo usa o membro Protobuf da competência, sem baixar o Parquet inteiro. O catálogo principal aceita CNPJ numérico; o índice experimental 1.1 também aceita CNPJ alfanumérico. A consulta remota ainda é experimental: erro de leitura não significa que a empresa esteja ausente do acervo.</p>
  <p class="fineprint notice"><strong>Consulta sujeita a indisponibilidade.</strong> Em <a href="https://github.com/franklinbaldo/ficha/issues/269#issuecomment-7032628482">ensaio independente no site público em 20/11/2026</a>, quatro fichas por CNPJ numérico (Banco do Brasil, Petrobras, Caixa e Correios) foram abertas na competência 2026-07, sem requisições Parquet/WASM. Essa amostra de uma competência não garante acesso contínuo, resultado para outros CNPJs nem disponibilidade de todos os arquivos. Uma falha de leitura, inclusive HTTP 404, não comprova ausência cadastral. A busca por nome ainda usa Parquet sujeito a CORS. Já a comparação de CNPJ numérico nas competências Protobuf v1 usa registros menores; CNPJs alfanuméricos e competências sem essa camada não são comparáveis pela página História. Não há fallback para Parquet. Se precisar, <a href="/ficha/acervo/">consulte os arquivos do catálogo principal</a>. O índice experimental tem catálogo separado. <a href="https://github.com/franklinbaldo/ficha/issues/208">Veja os testes e limites</a>.</p>
</section>
<section class="workspace" aria-labelledby="consulta-empresa">
  <h2 id="consulta-empresa">Consultar CNPJ</h2>
  <nav aria-label="Índice da ficha"><a id="empresa-indice-legacy" href="/ficha/empresa/?indice=1.0">Catálogo principal (1.0)</a> · <a id="empresa-indice-v11" href="/ficha/empresa/?indice=1.1">Índice experimental (1.1)</a></nav>
  <p class="fineprint" id="empresa-indice-ativo">Identificando o índice solicitado…</p>
  <form id="empresa-form" class="query-form" role="search">
    <div class="form-field"><label id="empresa-cnpj-label" for="empresa-cnpj">CNPJ completo numérico (14 dígitos)</label><input type="search" id="empresa-cnpj" disabled name="cnpj" maxlength="24" inputmode="numeric" autocomplete="off" required placeholder="00.000.000/0001-00"></div>
    <div class="form-field"><label for="empresa-competencia">Competência dos dados</label><select id="empresa-competencia" disabled name="competencia" required></select></div>
    <button class="button-primary" id="empresa-enviar" disabled type="submit" aria-label="Abrir ficha">Abrir ficha</button>
  </form>
  <p class="fineprint" id="empresa-index-notice">O catálogo principal utiliza o perfil numérico. A História permanece restrita ao catálogo principal: a comparação alfanumérica ainda não está disponível.</p>
  <p class="interface-status" id="empresa-estado" role="status" aria-live="polite">Preparando o catálogo de competências…</p>
  <div id="empresa-resultado" class="result-panel" aria-label="Ficha da empresa"></div>
  <noscript><p>Para consultar a ficha no navegador é necessário JavaScript. O <a href="/ficha/acervo/">catálogo principal</a> pode ser consultado separadamente.</p></noscript>
</section>
<section class="footnote-section">
  <h2>O que é uma ficha?</h2>
  <p>Um recorte do cadastro público da Receita Federal em uma competência. A ficha não comprova a situação atual da empresa e não substitui certidões ou documentos oficiais.</p>
  <p><a href="/ficha/historia/">Comparar competências do catálogo principal</a> · <a href="/ficha/acervo/">Conferir fontes do catálogo principal</a></p>
</section>
