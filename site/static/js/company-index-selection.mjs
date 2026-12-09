export function companyIndex(params) {
  const values = params.getAll('indice');
  if (values.length === 0) return '1.0';
  if (values.length !== 1 || !['1.0','1.1'].includes(values[0])) {
    throw new Error('Índice solicitado inválido ou ambíguo. Escolha o índice da consulta.');
  }
  return values[0];
}

export async function loadCompanySelection(params, {loadLegacy,loadV11}) {
  const index = companyIndex(params);
  const manifest = await (index === '1.1' ? loadV11 : loadLegacy)();
  if (!manifest) throw new Error('Índice ' + index + ' indisponível; nenhuma consulta em outro índice foi realizada.');
  const dates = [...manifest.snapshots].map(s => s.date).sort().reverse();
  const requested = params.getAll('competencia');
  const date = requested.length === 0 ? manifest.current :
    requested.length === 1 ? requested[0] : '';
  const valid = dates.includes(date);
  return {index,manifest,dates,date:valid ? date : '',
    valid, label:index === '1.1' ? 'Índice experimental Protobuf 1.1' : 'Catálogo principal Protobuf 1.0'};
}

export function requireCompanyIndexResult(index,result) {
  if (!['1.0','1.1'].includes(index) || !result || result.decoderProfile !== index+'.0') {
    throw new Error('Perfil de leitura divergente do índice escolhido; consulta inconclusiva');
  }
  const declared = result.declaredWire === index+'.0' && result.wireProvenance === 'declared';
  const assumed = index === '1.0' && result.declaredWire === null && result.wireProvenance === 'legacy-assumed';
  if (!declared && !assumed) throw new Error('Versão de wire divergente do índice escolhido; consulta inconclusiva');
  return result;
}

export function companyIndexNavigation(index) {
  if (!['1.0','1.1'].includes(index)) throw new Error('Índice inválido');
  return {
    legacyHref:'/ficha/empresa/?indice=1.0',
    experimentalHref:'/ficha/empresa/?indice=1.1',
    comparisonSupported:index==='1.0',
    inputMode:index==='1.1'?'text':'numeric',
    inputLabel:index==='1.1'?'CNPJ completo, numérico ou alfanumérico':'CNPJ completo numérico (14 dígitos)',
    notice:index==='1.1'?'Índice experimental separado. A competência de referência do catálogo principal não muda. Sem consulta automática em outro índice.':'Catálogo principal. CNPJ alfanumérico ainda não é atendido neste perfil.',
  };
}
