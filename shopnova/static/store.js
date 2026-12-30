document.querySelectorAll('[data-step]').forEach(button => {
  button.addEventListener('click', () => {
    const input = button.parentElement.querySelector('input');
    input.value = Math.max(Number(input.min || 1), Math.min(Number(input.max || 1000), Number(input.value || 1) + Number(button.dataset.step)));
    input.dispatchEvent(new Event('change', { bubbles: true }));
  });
});
document.querySelectorAll('[data-dismiss]').forEach(button => button.addEventListener('click', () => button.closest('.toast').remove()));
document.querySelectorAll('form').forEach(form => form.addEventListener('submit', () => {
  if (!form.checkValidity()) return;
  const button = form.querySelector('button[type="submit"], button:not([type])');
  if (button && form.method.toLowerCase() === 'post') {
    button.classList.add('is-loading');
    button.setAttribute('aria-busy', 'true');
    setTimeout(() => { button.disabled = true; }, 0);
  }
}));
