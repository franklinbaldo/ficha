import test from 'node:test';
import assert from 'node:assert/strict';
import { planStreet } from '../static/js/street-plan.mjs';
const types=['RUA','AVENIDA','TRAVESSA','ALAMEDA','PRACA','ESTRADA','RODOVIA','VILA','LARGO'];
const abbrevs=['R','AV','TV','AL','PCA','PC','EST','ROD','VL','LG'];
const plan=(term,mode='name')=>planStreet({term,mode,uf:'SP',municipality:'0012'});
for(const prefix of types) {
 test(`name strips full ${prefix} with period`,()=>assert.deepEqual(plan(`${prefix}. São João`).params,['SP','0012','SAO JOAO']));
 test(`name retains normal ${prefix} behavior`,()=>assert.equal(plan(`${prefix} São João`).params.at(-1),'SAO JOAO'));
}
for(const prefix of abbrevs) test(`name retains abbreviated ${prefix}`,()=>assert.equal(plan(`${prefix}. São João`).params.at(-1),'SAO JOAO'));
test('short name after full dotted type rejected',()=>assert.throws(()=>plan('Rua. AB'),/três letras/));
test('unknown dotted word stays literal',()=>assert.equal(plan('DR. Silva').params.at(-1),'DR. SILVA'));
test('typed full dotted type stays literal as published',()=>assert.equal(plan('Praça. São João','typed').params.at(-1),'PRACA. SAO JOAO'));
test('literal SQL pattern and filters unchanged',()=>{const q=plan('Avenida. A%_BC');assert.deepEqual(q.params,['SP','0012','A%_BC']);assert.match(q.sql,/contains\(logradouro_normalizado, \?\)/);assert.match(q.sql,/LIMIT 51$/)});
