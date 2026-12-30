const items = document.querySelector('#items');
if (items) {
  document.querySelector('#add-item').addEventListener('click', () => {
    if (items.children.length >= 50) return;
    const row = items.firstElementChild.cloneNode(true);
    row.querySelector('input').value = '1';
    items.appendChild(row);
  });
  items.addEventListener('click', (event) => {
    if (event.target.matches('.remove-item') && items.children.length > 1) {
      event.target.closest('.item-row').remove();
    }
  });
}
