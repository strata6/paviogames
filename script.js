(function(){
const menuButton=document.querySelector('.menu-toggle');
const menu=document.querySelector('.nav-links');
if(menuButton&&menu){menuButton.addEventListener('click',()=>{const isOpen=menu.classList.toggle('open');menuButton.setAttribute('aria-expanded',String(isOpen));});}
const current=(location.pathname.split('/').pop()||'index.html');
document.querySelectorAll('.nav-links a').forEach(link=>{
  const target=link.getAttribute('href');
  if(target===current || (current==='library.html'&&target==='arcade.html')) link.classList.add('active');
});

})();
