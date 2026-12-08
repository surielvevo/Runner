// Pruebas de reuniones.mjs (sin red). Correr: npm test (desde cupos/).
import test from 'node:test';
import assert from 'node:assert/strict';
import { diasEnOrden, unirFilasNrc, unirPorNrc } from '../reuniones.mjs';

const fila = (o) => ({
  periodo: '202710', nrc: '12846', clave: 'EST2110', seccion: '01', tipo: 'Teoria',
  dias: 'JU', horario: '19 a 22', aula: 'A-1', edificio: 'FC', cupos: 40, inscritos: 30, disponibles: 10,
  ...o,
});

test('diasEnOrden entiende los códigos de la UASD y rechaza lo raro', () => {
  assert.deepEqual(diasEnOrden('MILU'), ['LU', 'MI']);
  assert.deepEqual(diasEnOrden('LUMAMIJUVI'), ['LU', 'MA', 'MI', 'JU', 'VI']);
  assert.deepEqual(diasEnOrden('lu mi'), ['LU', 'MI']);
  assert.equal(diasEnOrden(''), null);
  assert.equal(diasEnOrden('L'), null);
  assert.equal(diasEnOrden('XX'), null);
});

test('una sola fila o filas idénticas: la de siempre, sin horarios', () => {
  const a = fila();
  assert.deepEqual(unirFilasNrc([a]), { ...a, horarios: null });
  const r = unirFilasNrc([a, fila({ disponibles: 9 })]);
  assert.equal(r.dias, 'JU');
  assert.equal(r.horario, '19 a 22');
  assert.equal(r.horarios, null);
  assert.equal(r.disponibles, 9, 'los cupos salen de la última fila, como antes');
});

test('dos días a la misma hora: se juntan en el formato de siempre', () => {
  const r = unirFilasNrc([fila({ dias: 'JU' }), fila({ dias: 'MA' })]);
  assert.equal(r.dias, 'MAJU');
  assert.equal(r.horario, '19 a 22');
  assert.equal(r.horarios, null);
});

test('días a horas distintas: la primera de la semana arriba y todas en horarios', () => {
  const r = unirFilasNrc([
    fila({ dias: 'MI', horario: '10 a 12', aula: 'B-2' }),
    fila({ dias: 'LU', horario: '08 a 10', aula: 'A-1' }),
  ]);
  assert.equal(r.dias, 'LU');
  assert.equal(r.horario, '08 a 10');
  assert.equal(r.aula, 'A-1');
  assert.deepEqual(r.horarios, [
    { dias: 'LU', horario: '08 a 10', aula: 'A-1', edificio: 'FC' },
    { dias: 'MI', horario: '10 a 12', aula: 'B-2', edificio: 'FC' },
  ]);
});

test('mismo día a dos horas: ordena por la hora', () => {
  const r = unirFilasNrc([fila({ dias: 'SA', horario: '13 a 15' }), fila({ dias: 'SA', horario: '08 a 10' })]);
  assert.equal(r.horario, '08 a 10');
  assert.equal(r.horarios.length, 2);
});

test('días en formato desconocido: como antes (la última fila)', () => {
  const r = unirFilasNrc([fila({ dias: 'JU' }), fila({ dias: 'X1', horario: '08 a 10' })]);
  assert.equal(r.dias, 'X1');
  assert.equal(r.horarios, null);
});

test('la última fila sin día ni hora toma los de la otra', () => {
  const r = unirFilasNrc([fila({ dias: 'VI', horario: '09 a 12' }), fila({ dias: '', horario: '' })]);
  assert.equal(r.dias, 'VI');
  assert.equal(r.horario, '09 a 12');
});

test('unirPorNrc agrupa por periodo y NRC sin mezclar secciones', () => {
  const r = unirPorNrc([
    fila({ nrc: '1', dias: 'LU', horario: '08 a 10' }),
    fila({ nrc: '2' }),
    fila({ nrc: '1', dias: 'MI', horario: '10 a 12' }),
  ]);
  assert.equal(r.length, 2);
  assert.equal(r[0].nrc, '1');
  assert.equal(r[0].horarios.length, 2);
  assert.equal(r[1].nrc, '2');
  assert.equal(r[1].horarios, null);
});
