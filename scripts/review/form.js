'use strict';
const form = document.querySelector('#review');
if (form) {
  let lastBody = null;
  let lastId = null;
  for (const row of form.querySelectorAll('tr[data-pending="true"]')) {
    const decision = row.querySelector('.decision');
    const parts = row.querySelector('.parts');
    function addPart() {
      const part = document.createElement('div');
      part.className = 'part';
      const label = document.createElement('label');
      label.textContent = 'Property';
      const select = row.querySelector('.property').cloneNode(true);
      select.className = 'split-property';
      label.append(select);
      const weightLabel = document.createElement('label');
      weightLabel.textContent = 'Percentage';
      const weight = document.createElement('input');
      weight.className = 'percentage';
      weight.type = 'number'; weight.min = '0.01'; weight.max = '100'; weight.step = '0.01';
      weight.placeholder = '50.00';
      weightLabel.append(weight);
      const remove = document.createElement('button');
      remove.type = 'button'; remove.textContent = 'Remove';
      remove.addEventListener('click', () => part.remove());
      part.append(label, weightLabel, remove); parts.append(part);
    }
    row.querySelector('.add').addEventListener('click', addPart);
    decision.addEventListener('change', () => {
      row.querySelector('.single').hidden = decision.value !== 'ASSIGN_PROPERTY';
      row.querySelector('.split').hidden = decision.value !== 'SPLIT';
      if (decision.value === 'SPLIT' && parts.children.length === 0) { addPart(); addPart(); }
    });
  }
  form.addEventListener('submit', async event => {
    event.preventDefault();
    const button = document.querySelector('#submit');
    const output = document.querySelector('#result');
    try {
      const responses = [...form.querySelectorAll('tr[data-pending="true"]')].map(row => {
        const decision = row.querySelector('.decision').value;
        const response = {transaction_id: Number(row.dataset.id), decision, notes: row.querySelector('.notes').value};
        if (decision === 'ASSIGN_PROPERTY') response.property_id = row.querySelector('.property').value;
        if (decision === 'SPLIT') {
          response.allocations = [...row.querySelectorAll('.part')].map(part => {
            const raw = part.querySelector('.percentage').value;
            if (!/^\d+(\.\d{1,2})?$/.test(raw)) throw new Error('Enter percentages with at most two decimal places.');
            const [whole, fraction = ''] = raw.split('.');
            return {property_id: part.querySelector('.split-property').value, percentage: `${whole}.${fraction.padEnd(2, '0')}`};
          });
        }
        return response;
      });
      const data = {declared_name: document.querySelector('#name').value,
        payload: {review_request_id: form.dataset.request, request_version: Number(form.dataset.version), responses}};
      const body = JSON.stringify(data);
      // Lost response: retain the ID while the content remains identical.
      if (body !== lastBody) { lastId = crypto.randomUUID(); lastBody = body; }
      data.payload.submission_id = lastId;
      button.disabled = true; output.textContent = 'Saving responses…';
      const response = await fetch(`/review/${form.dataset.request}/submit`, {
        method: 'POST', credentials: 'same-origin', headers: {'Content-Type': 'application/json', 'X-CSRF-Token': form.dataset.csrf},
        body: JSON.stringify(data)
      });
      const result = await response.json();
      if (!response.ok) throw new Error(result.error || 'Unable to save; retry this submission.');
      output.textContent = `Saved. ${result.accepted} assignments accepted; ${result.pending} pending. Accepted assignments still require accounting processing. Reload saved responses before submitting more.`;
      for (const control of form.querySelectorAll('input,select,textarea,button')) control.disabled = true;
    } catch (error) {
      output.textContent = error.message; button.disabled = false;
    }
  });
}
