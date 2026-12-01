export async function openSimulation(request,button) {
  const text=button.textContent;
  button.disabled=true;
  button.textContent='Загрузка…';
  try {
    const simulator=await import('./app.mjs');
    simulator.loadImported(structuredClone(request));
    location.hash='#simulator';
  } catch(error) {
    button.textContent='Повторить загрузку';
    console.error(error);
  } finally {
    button.disabled=false;
    if(button.textContent==='Загрузка…')button.textContent=text;
  }
}
