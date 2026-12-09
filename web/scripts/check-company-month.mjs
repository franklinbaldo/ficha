import assert from 'node:assert/strict';

export async function checkCompanyMonth(page,base,viewport,view){
  if(viewport.name==='mobile'){
    let gets=0;
    page.on('request',r=>{if(r.url().includes('archive.org/'))gets++;});
    const date=await page.locator('#empresa-competencia').inputValue();
    for(const query of ['competencia=','competencia='+date+'&competencia='+date]){
      const url=base+'empresa/?cnpj=33000167000101&'+query+'#teste';
      await page.goto(url);
      await page.waitForFunction(()=>document.querySelector('#empresa-estado').textContent.includes('inválida ou ambígua'));
      const month=page.locator('#empresa-competencia');
      assert.equal(await month.inputValue(),'');
      await page.locator('#empresa-enviar').click();
      await page.waitForLoadState('networkidle');
      assert.equal(page.url(),url);
      assert.equal(await page.locator('#empresa-resultado').textContent(),'');
      await month.selectOption(date);
      assert.equal(await month.inputValue(),date);
    }
    assert.equal(gets,0);
    view.checks.push({page:'empresa-explicit-invalid',archiveGets:gets});
  }
}
