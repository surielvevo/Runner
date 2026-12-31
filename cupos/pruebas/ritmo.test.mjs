// Pruebas de ritmo.mjs (sin red). Correr: npm test (desde cupos/).
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import {
  NIVELES, NIVEL_LENTO, ritmoInicial, ajustarRitmo,
  CLASES, resumenSecciones, claseRelectura, intervaloRelectura, respuestaSinSecciones, filasParaAnotarLectura, ordenPeriodo, NUEVA_SECCION_MS,
  turnosJustos, fueraDeLista, compararLectura, confirmarFaltantes, periodoDominante, esBloqueoDuro, esErrorDeBloqueo, descansoMin,
  CALMA, anotarCalma, enCalma, APERTURAS, enApertura,
} from '../ritmo.mjs';

const lote = (intentadas, ok, frenos = 0, bloqueos = 0, retryAfterS = 0) => ({ intentadas, ok, frenos, bloqueos, retryAfterS });

test('arranca prudente sin memoria y respeta el ritmo aprendido reciente', () => {
  assert.equal(ritmoInicial(null).nivel, 4);
  const ahora = 1_000_000_000_000;
  assert.equal(ritmoInicial({ nivel: 5, t: ahora - 60_000 }, { ahora }).nivel, 5);
  // Memoria de hace más de 6 h: se ignora.
  assert.equal(ritmoInicial({ nivel: 6, t: ahora - 7 * 3_600_000 }, { ahora }).nivel, 4);
  // Nunca más rápido que el tope.
  assert.equal(ritmoInicial({ nivel: 0, t: ahora }, { ahora, tope: 1 }).nivel, 1);
  assert.equal(ritmoInicial({ nivel: 0, t: ahora }, { ahora, tope: 0 }).nivel, 0);
});

test('el primer freno baja el ritmo y pausa; los siguientes doblan la pausa', () => {
  let r = { nivel: 1, buenos: 0, malos: 0 };
  let a = ajustarRitmo(r, lote(10, 7, 3));
  assert.equal(a.motivo, 'freno');
  assert.equal(a.ritmo.nivel, 2);
  assert.equal(a.pausaMs, 30_000);
  a = ajustarRitmo(a.ritmo, lote(10, 0, 10));          // casi todo frenado: baja 2
  assert.equal(a.ritmo.nivel, 4);
  assert.equal(a.pausaMs, 60_000);
  a = ajustarRitmo(a.ritmo, lote(3, 0, 3));
  assert.equal(a.ritmo.nivel, NIVEL_LENTO);
  assert.equal(a.pausaMs, 120_000);
  // Nunca pasa del escalón más lento ni de 10 min de pausa.
  for (let i = 0; i < 20; i++) a = ajustarRitmo(a.ritmo, lote(2, 0, 2));
  assert.equal(a.ritmo.nivel, NIVEL_LENTO);
  assert.equal(a.pausaMs, 10 * 60_000);
});

test('respeta el Retry-After de la UASD (con tope de 1 h)', () => {
  const r = { nivel: 3, buenos: 0, malos: 0 };
  assert.equal(ajustarRitmo(r, lote(4, 0, 4, 0, 300)).pausaMs, 300_000);
  assert.equal(ajustarRitmo(r, lote(4, 0, 4, 0, 99_999)).pausaMs, 60 * 60_000);
});

test('un lote frenado sin ninguna consulta intentada también cuenta como freno', () => {
  const a = ajustarRitmo({ nivel: 3, buenos: 0, malos: 0 }, lote(0, 0, 3));
  assert.equal(a.motivo, 'freno');
  assert.ok(a.ritmo.nivel > 3);
});

test('sube un escalón tras 3 lotes limpios y nunca pasa el tope', () => {
  let r = { nivel: 4, buenos: 0, malos: 0 };
  r = ajustarRitmo(r, lote(10, 10)).ritmo;
  r = ajustarRitmo(r, lote(10, 10)).ritmo;
  assert.equal(r.nivel, 4);
  const a = ajustarRitmo(r, lote(10, 10));
  assert.equal(a.motivo, 'sube');
  assert.equal(a.ritmo.nivel, 3);
  let t = { nivel: 1, buenos: 0, malos: 0 };
  for (let i = 0; i < 10; i++) t = ajustarRitmo(t, lote(10, 10), { tope: 1 }).ritmo;
  assert.equal(t.nivel, 1);
});

test('ruido sin freno (errores sueltos) mantiene el ritmo y corta la racha buena', () => {
  const a = ajustarRitmo({ nivel: 2, buenos: 2, malos: 0 }, lote(40, 39, 1));
  assert.equal(a.motivo, 'estable');
  assert.equal(a.ritmo.nivel, 2);
  assert.equal(a.ritmo.buenos, 0);
  assert.equal(a.pausaMs, 0);
});

test('los escalones van de rápido a lento', () => {
  for (let i = 1; i < NIVELES.length; i++) {
    const a = NIVELES[i - 1], b = NIVELES[i];
    assert.ok(b.conc <= a.conc && b.gapMin >= a.gapMin && b.gapMax >= b.gapMin, `nivel ${i}`);
  }
});

test('compararLectura: igual = sin cambio; otro número o sección nueva = cambio', () => {
  const filas = [{ nrc: '1', disponibles: 5 }, { nrc: '2', disponibles: 0 }];
  assert.equal(compararLectura(null, filas).cambio, true);
  const { mapa } = compararLectura(null, filas);
  assert.equal(compararLectura(mapa, filas).cambio, false);
  assert.equal(compararLectura(mapa, [{ nrc: '1', disponibles: 4 }, { nrc: '2', disponibles: 0 }]).cambio, true);
  assert.equal(compararLectura(mapa, [...filas, { nrc: '3', disponibles: 9 }]).cambio, true);
});

test('compararLectura: una sección que falta no es cambio y se recuerda mientras está pendiente', () => {
  const antes = { 1: 5, 2: 7 };
  const r = compararLectura(antes, [{ nrc: '1', disponibles: 5 }], ['2']);
  assert.equal(r.cambio, false);
  assert.deepEqual(r.mapa, { 1: 5, 2: 7 });
  // Si reaparece igual, sigue sin cambio (era una respuesta a medias).
  assert.equal(compararLectura(r.mapa, [{ nrc: '1', disponibles: 5 }, { nrc: '2', disponibles: 7 }]).cambio, false);
});

test('confirmarFaltantes: solo se cierra lo que faltó dos lecturas seguidas', () => {
  let r = confirmarFaltantes(new Set(), ['P|1', 'P|2']);
  assert.deepEqual(r.cerrar, []);
  assert.deepEqual(r.pendientes.sort(), ['P|1', 'P|2']);
  r = confirmarFaltantes(new Set(r.pendientes), ['P|2', 'P|3']);
  assert.deepEqual(r.cerrar, ['P|2']);
  assert.deepEqual(r.pendientes, ['P|3']);
  // La que reapareció (P|1) ya no está pendiente.
  assert.ok(!r.pendientes.includes('P|1'));
});

test('periodoDominante elige el periodo con más secciones', () => {
  assert.equal(periodoDominante([{ periodo: 'A' }, { periodo: 'B' }, { periodo: 'B' }]), 'B');
  assert.equal(periodoDominante([]), null);
});

test('reconoce el veto de la UASD y los bloqueos de Cloudflare; no confunde la página buena', () => {
  assert.equal(esBloqueoDuro('UASD · 403 Prohibido por el servidor'), true);
  assert.equal(esBloqueoDuro('Access denied | app.uasd.edu.do used Cloudflare to restrict access'), true);
  assert.equal(esBloqueoDuro('Error 1020'), true);
  assert.equal(esBloqueoDuro('403 Forbidden'), true);
  assert.equal(esBloqueoDuro('Programacion Docente Por Asignatura | UASD'), false);
  assert.equal(esBloqueoDuro(''), false);
});

test('clasifica como bloqueo el 403 de getCampus (antes salía como error y se relanzaba cada 35 s)', () => {
  assert.equal(esErrorDeBloqueo('page.evaluate: Error: HTTP 403 isHTML=true\n    at xhr.onload'), true);
  assert.equal(esErrorDeBloqueo('IP_BLOQUEADA::UASD · 403 Prohibido por el servidor'), true);
  assert.equal(esErrorDeBloqueo('No se pudo pasar Cloudflare (título="Un momento")'), true);
  assert.equal(esErrorDeBloqueo('TypeError: x is not a function'), false);
});

test('escalera de descanso de una IP bloqueada', () => {
  assert.deepEqual([0, 1, 2, 3, 4, 5, 6, 9].map(descansoMin), [0, 3, 8, 15, 25, 35, 45, 45]);
});

test('umbral: el escalón que provocó un castigo largo queda vedado 6 h', () => {
  const ahora = 1_000_000_000_000;
  // En el escalón 3 la UASD castiga 15 min: baja a 4 y el 3 queda vedado.
  let a = ajustarRitmo({ nivel: 3, buenos: 0, malos: 0 }, lote(6, 3, 3, 0, 900), { ahora });
  assert.equal(a.ritmo.nivel, 4);
  assert.equal(a.ritmo.umbral, 4);
  assert.equal(a.pausaMs, 900_000);
  // Muchos lotes limpios después: no vuelve al 3 mientras dure el umbral.
  let r = a.ritmo;
  for (let i = 0; i < 12; i++) r = ajustarRitmo(r, lote(10, 10), { ahora: ahora + 60_000 * i }).ritmo;
  assert.equal(r.nivel, 4);
  // Pasadas 6 h, puede volver a probar el 3 (y más rápido) con cuidado.
  const despues = ahora + 7 * 3_600_000;
  for (let i = 0; i < 3; i++) r = ajustarRitmo(r, lote(10, 10), { ahora: despues }).ritmo;
  assert.equal(r.nivel, 3);
});

test('umbral: un freno corto aislado no veda nada; dos seguidos sí', () => {
  const ahora = 1_000_000_000_000;
  let a = ajustarRitmo({ nivel: 2, buenos: 0, malos: 0 }, lote(10, 7, 3), { ahora });
  assert.equal(a.ritmo.umbral, null);
  a = ajustarRitmo(a.ritmo, lote(10, 7, 3), { ahora });
  assert.equal(a.ritmo.umbral, 4);           // se frenó en el 3 → vedado hasta el 4
  assert.equal(a.ritmo.nivel, 4);
});

test('el umbral aprendido viaja entre ciclos y caduca solo', () => {
  const ahora = 1_000_000_000_000;
  const guardado = { nivel: 2, t: ahora - 60_000, umbral: 5, umbralHasta: ahora + 3_600_000 };
  const r = ritmoInicial(guardado, { ahora });
  assert.equal(r.nivel, 5);
  assert.equal(r.umbral, 5);
  const caducado = ritmoInicial({ ...guardado, umbralHasta: ahora - 1 }, { ahora });
  assert.equal(caducado.nivel, 2);
  assert.equal(caducado.umbral, null);
});

test('umbral reincidente: castigado al caducar el veto, el siguiente dura el doble (tope 7 días)', () => {
  const H = 3_600_000;
  const t0 = 1_000_000_000_000;
  // Caso real del 22-nov: umbral 5 (6 h) caduca, sube al 4 tras 3 lotes limpios y la UASD castiga 1 h.
  let r = ritmoInicial({ nivel: 5, t: t0 - 60_000, umbral: 5, umbralHasta: t0 + 60_000, umbralHoras: 6 }, { ahora: t0 });
  assert.equal(r.umbral, 5);
  const t1 = t0 + 2 * 60_000;                      // el veto ya caducó
  for (let i = 0; i < 3; i++) r = ajustarRitmo(r, lote(10, 10), { ahora: t1 }).ritmo;
  assert.equal(r.nivel, 4);                        // prueba el escalón que estaba vedado
  assert.equal(r.umbral, null);
  assert.equal(r.previo.umbral, 5);                // pero recuerda el veto recién caducado
  let a = ajustarRitmo(r, lote(5, 2, 3, 0, 3600), { ahora: t1 + 60_000 });
  assert.equal(a.ritmo.umbral, 5);
  assert.equal(a.ritmo.umbralHoras, 12);
  assert.equal(a.ritmo.umbralHasta, t1 + 60_000 + 12 * H);
  assert.equal(a.pausaMs, H);
  // (2026-11-23) Cada reincidencia sigue doblando: 24, 48, 96 y 168 h (7 días), y no pasa de ahí.
  const esperadas = [24, 48, 96, 168, 168];
  for (const horas of esperadas) {
    const t = a.ritmo.umbralHasta + 60_000;
    a = ajustarRitmo({ ...a.ritmo, nivel: 4, malos: 0 }, lote(5, 2, 3, 0, 3600), { ahora: t });
    assert.equal(a.ritmo.umbral, 5);
    assert.equal(a.ritmo.umbralHoras, horas);
    assert.equal(a.ritmo.umbralHasta, t + horas * H);
  }
});

test('umbral: caso real del 23-nov, el veto de 24 h caduca, la prueba sale castigada y el siguiente dura 48 h', () => {
  const H = 3_600_000;
  const t0 = 1_000_000_000_000;
  // Parte 1 a las 20:56 UTC: «umbral 5 hasta 20:56 UTC (24 h, reincidió)» acaba de caducar.
  let r = ritmoInicial({ nivel: 5, t: t0 - 60_000, umbral: 5, umbralHasta: t0 - 1, umbralHoras: 24 }, { ahora: t0 });
  assert.equal(r.umbral, null);
  assert.equal(r.previo.horas, 24);
  for (let i = 0; i < 3; i++) r = ajustarRitmo(r, lote(4, 4), { ahora: t0 + i * 60_000 }).ritmo;
  assert.equal(r.nivel, 4);                        // prueba el escalón vedado…
  const a = ajustarRitmo(r, lote(4, 1, 3, 0, 2861), { ahora: t0 + 5 * 60_000 });
  assert.equal(a.ritmo.nivel, 5);                  // …la UASD castiga (429 + Retry-After 2861 s)
  assert.equal(a.ritmo.umbral, 5);
  assert.equal(a.ritmo.umbralHoras, 48);           // antes se quedaba en 24 h y se repetía cada día
  assert.equal(a.pausaMs, 2861 * 1000);
});

test('umbral: si el veto caducó hace más de 3 h, o el castigo es en un escalón más lento, vuelve a 6 h', () => {
  const H = 3_600_000;
  const t0 = 1_000_000_000_000;
  const caducado = { nivel: 4, buenos: 0, malos: 0, umbral: 5, umbralHasta: t0 - 4 * H, umbralHoras: 12 };
  let a = ajustarRitmo(caducado, lote(5, 2, 3, 0, 3600), { ahora: t0 });
  assert.equal(a.ritmo.umbralHoras, 6);
  // Veto 5 activo y castigo en el 5 (permitido): es un escalón nuevo, 6 h.
  a = ajustarRitmo({ nivel: 5, buenos: 0, malos: 0, umbral: 5, umbralHasta: t0 + H, umbralHoras: 12 }, lote(5, 2, 3, 0, 3600), { ahora: t0 });
  assert.equal(a.ritmo.umbral, 6);
  assert.equal(a.ritmo.umbralHoras, 6);
});

test('umbral: cada parte lo desfasa para no volver a probar las tres a la vez', () => {
  const t0 = 1_000_000_000_000;
  const base = ajustarRitmo({ nivel: 3, buenos: 0, malos: 0 }, lote(6, 3, 3, 0, 900), { ahora: t0 });
  const parte3 = ajustarRitmo({ nivel: 3, buenos: 0, malos: 0 }, lote(6, 3, 3, 0, 900), { ahora: t0, desfaseMs: 140 * 60_000 });
  assert.equal(parte3.ritmo.umbralHasta - base.ritmo.umbralHasta, 140 * 60_000);
  // El desfase solo mueve el momento de la prueba, no el ritmo de ahora.
  assert.equal(parte3.ritmo.nivel, base.ritmo.nivel);
});

test('el veto recién caducado viaja entre ciclos (y se olvida a las 3 h)', () => {
  const H = 3_600_000;
  const t0 = 1_000_000_000_000;
  const guardado = { nivel: 4, t: t0 - 60_000, umbral: null, umbralHasta: 0, previo: { umbral: 5, hasta: t0 - H, horas: 12 } };
  assert.deepEqual(ritmoInicial(guardado, { ahora: t0 }).previo, { umbral: 5, hasta: t0 - H, horas: 12 });
  assert.equal(ritmoInicial(guardado, { ahora: t0 + 3 * H }).previo, null);
});

test('respuesta con filas pero sin ninguna sección válida', () => {
  // Materia que nunca tuvo secciones: se da por leída (no vuelve en cada ciclo) y no se reconcilia.
  assert.deepEqual(respuestaSinSecciones({ filas: 1, validas: 0, seccionesVigentes: 0 }), { leida: true, reconciliar: false });
  // (2026-11-29) Materia con secciones vigentes: también se da por leída (antes se volvía a pedir en
  // cada pasada para siempre y sus cupos viejos seguían a la vista) y se reconcilia como lista
  // vacía: el cierre sigue pidiendo dos lecturas seguidas (confirmarFaltantes).
  assert.deepEqual(respuestaSinSecciones({ filas: 1, validas: 0, seccionesVigentes: 4 }), { leida: true, reconciliar: true });
  // Lista vacía o con secciones válidas: no es este caso.
  assert.equal(respuestaSinSecciones({ filas: 0, validas: 0, seccionesVigentes: 0 }), null);
  assert.equal(respuestaSinSecciones({ filas: 3, validas: 3, seccionesVigentes: 0 }), null);
  assert.equal(respuestaSinSecciones({ filas: 3, validas: 2, seccionesVigentes: 5 }), null);
});

test('materia llena del todo: se anota la hora de lectura en una fila, sin tocar sus cupos', () => {
  const f = (clave, nrc, disponibles, scraped_at, periodo = 'Primer Semestre 2027') => ({ periodo, nrc, clave, cupos: 40, inscritos: 40 - disponibles, disponibles, scraped_at });
  const filas = [
    f('CFI3160', '1', 0, '2026-11-29T10:00:00Z'), f('CFI3160', '2', 0, '2026-11-29T12:00:00Z'),
    f('CFI3160', '9', 0, '2026-08-20T12:00:00Z', 'Segundo Semestre 2026'),       // el semestre pasado no se toca
    f('mat2590', '3', 0, '2026-11-10T12:00:00Z'),
    f('QUI0140', '4', 0, '2026-12-30T01:00:00Z'), f('QUI0140', '5', 3, '2026-12-29T01:00:00Z'),   // cierre por confirmar: no
  ];
  const r = filasParaAnotarLectura(filas, '2026-12-30T06:00:00Z');
  assert.deepEqual(r.map((x) => [x.clave, x.nrc, x.periodo, x.disponibles, x.inscritos, x.scraped_at]), [
    ['CFI3160', '2', 'Primer Semestre 2027', 0, 40, '2026-12-30T06:00:00Z'],
    ['mat2590', '3', 'Primer Semestre 2027', 0, 40, '2026-12-30T06:00:00Z'],
  ]);
  // El mismo NRC en dos semestres (HIS2590, 30-dic): manda el periodo nuevo aunque la fila vieja se leyera después, y un cupo
  // que quedó abierto en el semestre pasado no cuenta.
  const dos = [
    { clave: 'HIS2590', nrc: '48171', periodo: 'Segundo Semestre 2026', disponibles: 3, scraped_at: '2026-12-30T05:00:00Z' },
    { clave: 'HIS2590', nrc: '48171', periodo: 'Primer Semestre 2027', disponibles: 0, scraped_at: '2026-11-29T05:00:00Z' },
  ];
  for (const orden of [dos, [...dos].reverse()]) {
    assert.deepEqual(filasParaAnotarLectura(orden, 'T'), [{ ...dos[1], scraped_at: 'T' }]);
  }
  assert.ok(ordenPeriodo('Primer Semestre 2027') > ordenPeriodo('Segundo Semestre 2026'));
  assert.ok(ordenPeriodo('Segundo Semestre 2027') > ordenPeriodo('Verano 2027') && ordenPeriodo('Verano 2027') > ordenPeriodo('Primer Semestre 2027'));
  assert.deepEqual(filasParaAnotarLectura(null, 'x'), []);
  assert.deepEqual(filasParaAnotarLectura([{ clave: 'X' }], 'x'), []);
});

test('turnos justos: las vigiladas van al frente pero se turnan 1 a 1 con el catálogo', () => {
  assert.deepEqual(turnosJustos(['V1', 'V2', 'V3'], ['C1', 'C2']), ['V1', 'C1', 'V2', 'C2', 'V3']);
  assert.deepEqual(turnosJustos(['V1'], ['C1', 'C2', 'C3']), ['V1', 'C1', 'C2', 'C3']);
  assert.deepEqual(turnosJustos([], ['C1', 'C2']), ['C1', 'C2']);
  assert.deepEqual(turnosJustos(['V1', 'V2'], []), ['V1', 'V2']);
  assert.deepEqual(turnosJustos(), []);
  // Caso real del 28-nov (parte 1): 33 vigiladas vencidas y ~34 consultas por pasada. Antes las 34
  // eran vigiladas (y la demanda); ahora la mitad del catálogo entra en la misma pasada.
  const v = Array.from({ length: 33 }, (_, i) => `V${i}`), c = Array.from({ length: 690 }, (_, i) => `C${i}`);
  const pasada = turnosJustos(v, c).slice(0, 34);
  assert.equal(pasada.filter((x) => x.startsWith('V')).length, 17);
  assert.equal(pasada.filter((x) => x.startsWith('C')).length, 17);
  assert.equal(pasada[0], 'V0');        // la más atrasada de las vigiladas sigue siendo la primera
  // Ninguna se pierde ni se repite.
  assert.equal(new Set(turnosJustos(v, c)).size, 723);
});

// (2026-12-31) Selección Admin espera materias llenas: la UASD las quita de su lista y nadie las miraba hasta pedirla otra vez (2 h).
test('una materia llena que alguien espera se lee aunque la UASD ya no la liste', () => {
  const lista = new Set(['MAT0140', 'QUI0140']), base = { QUI0140: 12, FIS0180: 3, BIO0110: 5, VIEJA10: 0 };
  const f = (pedidas, mia = () => true) => fueraDeLista(pedidas, { enLista: (k) => lista.has(k), secciones: (k) => base[k] || 0, esMia: mia });
  assert.deepEqual(f(['FIS0180', 'QUI0140', 'BIO0110']), ['FIS0180', 'BIO0110']);   // la que sí está en la lista ya se lee
  assert.deepEqual(f(['VIEJA10', 'NOEXISTE', '']), []);                              // ni las que no abrieron ni las que no existen
  assert.deepEqual(f(['FIS0180', 'BIO0110'], (k) => k === 'BIO0110'), ['BIO0110']);  // cada parte, las suyas
  assert.deepEqual(f(['FIS0180', 'FIS0180']), ['FIS0180']);
  assert.deepEqual(f(new Set()), []);
});

// (2026-11-23) Reglas del dueño para la selección: por sección, activa desde 10, intensa desde 5,
// 11–20 periódica, > 20 no se toca. Sustituye a techoHoras/intervaloHoras (techo 8 h a las holgadas).
test('clase por sección: manda la abierta con menos cupos', () => {
  const c = (minAbierta, extra = {}) => claseRelectura({ minAbierta, ...extra });
  assert.equal(c(1), 'critica');
  assert.equal(c(5), 'critica');
  assert.equal(c(6), 'activa');
  assert.equal(c(10), 'activa');
  assert.equal(c(11), 'periodica');
  assert.equal(c(15), 'periodica');   // con 15 todavía hay cupos: no es vigilancia activa
  assert.equal(c(20), 'periodica');
  assert.equal(c(21), 'holgada');     // > 20: no se toca
  assert.equal(c(Infinity, { hayLlena: true }), 'agotada');         // todas llenas: ahí abren secciones
  assert.equal(c(30, { hayLlena: true }), 'caza');                  // llena + holgadas
  assert.equal(c(4, { hayLlena: true }), 'critica');                // llena + una casi agotada
  assert.equal(c(Infinity, { hayLlena: true, sinDetalle: true }), 'activa'); // sin detalle: prudente
  assert.equal(c(30, { nSecc: 0 }), 'sinSecciones');
});

test('vigilada por el agente: 6 min y al frente solo si está apretada', () => {
  assert.equal(claseRelectura({ minAbierta: 8, vigilada: true }), 'vigilada');
  assert.equal(claseRelectura({ minAbierta: 40, hayLlena: true, vigilada: true }), 'vigilada'); // caza su NRC lleno
  assert.equal(claseRelectura({ minAbierta: 15, vigilada: true }), 'periodica');
  assert.equal(claseRelectura({ minAbierta: 45, vigilada: true }), 'holgada');  // 75 así el 23-nov
  assert.equal(claseRelectura({ minAbierta: 3, vigilada: true, nSecc: 0 }), 'sinSecciones');
  assert.equal(intervaloRelectura('vigilada', { sinCambios: 0, speed: 0.5 }), 0.025);
  assert.equal(intervaloRelectura('vigilada', { sinCambios: 9, speed: 0.5 }), 0.1);
});

test('intervalo por clase: base × 2 por lectura igual, con techo; más apretada = más seguido', () => {
  assert.equal(intervaloRelectura('critica', { sinCambios: 0, speed: 0.5 }), 0.05);   // 3 min
  assert.equal(intervaloRelectura('critica', { sinCambios: 9, speed: 0.5 }), 0.25);   // 15 min
  assert.equal(intervaloRelectura('activa', { sinCambios: 9, speed: 0.5 }), 0.5);     // 30 min
  assert.equal(intervaloRelectura('caza', { sinCambios: 9, speed: 0.5 }), 2);
  assert.equal(intervaloRelectura('periodica', { sinCambios: 0, speed: 0.5 }), 1.5);
  assert.equal(intervaloRelectura('periodica', { sinCambios: 9, speed: 0.5 }), 4);
  assert.equal(intervaloRelectura('holgada', { sinCambios: 0, speed: 0.5 }), 12);
  assert.equal(intervaloRelectura('holgada', { sinCambios: 9, speed: 0.5 }), 24);
  assert.equal(intervaloRelectura('sinSecciones', { sinCambios: 0, speed: 0.5 }), 6);
  assert.equal(intervaloRelectura('sinSecciones', { sinCambios: 9, speed: 0.5 }), 12);
  assert.equal(intervaloRelectura('desconocida', { sinCambios: 9 }), 24);
  assert.ok(intervaloRelectura('critica', { speed: 0 }) > 0);
  const orden = ['vigilada', 'critica', 'activa', 'caza', 'periodica', 'holgada'];
  for (const k of ['agotada', 'nuevaSeccion']) assert.equal(intervaloRelectura(k, { sinCambios: 9, speed: 0.5 }), 0.5);
  for (const n of [0, 2, 9]) {
    for (let i = 1; i < orden.length; i++) {
      assert.ok(intervaloRelectura(orden[i], { sinCambios: n, speed: 0.5 }) >= intervaloRelectura(orden[i - 1], { sinCambios: n, speed: 0.5 }), `${orden[i]} (${n})`);
    }
  }
  for (const [k, v] of Object.entries(CLASES)) assert.ok(v.base > 0 && v.techo >= v.base * 0.5, k);
});

test('resumen de secciones desde la memoria de la última lectura', () => {
  assert.equal(resumenSecciones(null), null);
  assert.equal(resumenSecciones({ t: 1 }), null);
  assert.deepEqual(resumenSecciones({ d: { 1: 25, 2: 7, 3: 40 }, m: 7 }), { minAbierta: 7, hayLlena: false });
  assert.deepEqual(resumenSecciones({ d: { 1: 0, 2: 30 }, m: 0 }), { minAbierta: 30, hayLlena: true });
  // Sección llena que la UASD oculta: no está en d, pero m = 0 lo delata.
  assert.deepEqual(resumenSecciones({ d: { 1: 22 }, m: 0 }), { minAbierta: 22, hayLlena: true });
  assert.deepEqual(resumenSecciones({ d: {}, m: 0 }), { minAbierta: Infinity, hayLlena: true });
});

test('secciones nuevas: la materia que estrena NRC queda en vigilancia activa 6 h', () => {
  // compararLectura cuenta los NRC que no estaban en la lectura anterior.
  const fila = (nrc, disponibles) => ({ nrc, disponibles, periodo: 'P' });
  assert.equal(compararLectura(null, [fila('1', 20)]).nuevos, 0);            // primera vez: no es «nueva»
  assert.equal(compararLectura({ 1: 20 }, [fila('1', 20)]).nuevos, 0);
  const r = compararLectura({ 1: 20 }, [fila('1', 20), fila('2', 30)]);
  assert.equal(r.nuevos, 1);
  assert.equal(r.cambio, true);
  assert.equal(compararLectura({}, [fila('7', 40)]).nuevos, 1);              // abrió la primera sección
  assert.equal(compararLectura({ 1: 20, 2: 5 }, [fila('1', 20), fila('2', 4)]).nuevos, 0);
  // Con > 20 cupos en todas sería holgada (24 h); tras estrenar sección, activa (≤ 30 min).
  assert.equal(claseRelectura({ minAbierta: 30, recienNueva: true }), 'nuevaSeccion');
  assert.equal(claseRelectura({ minAbierta: 30, hayLlena: true, recienNueva: true }), 'nuevaSeccion');
  assert.equal(claseRelectura({ minAbierta: 3, recienNueva: true }), 'critica');   // lo más apretado manda
  assert.equal(claseRelectura({ minAbierta: 30, recienNueva: false }), 'holgada');
  assert.equal(NUEVA_SECCION_MS, 6 * 3_600_000);
});

test('una sección por confirmar (dejó de salir una vez) se relee ya, sin tocar la doble confirmación', () => {
  assert.equal(claseRelectura({ minAbierta: 25, porConfirmar: true }), 'vigilada');
  assert.equal(claseRelectura({ minAbierta: 25 }), 'holgada');
  assert.equal(claseRelectura({ nSecc: 0, porConfirmar: true }), 'sinSecciones');
  assert.ok(intervaloRelectura('vigilada', { sinCambios: 4 }) <= 0.1);
  // Sigue cerrando solo lo que faltó DOS lecturas seguidas.
  const a = confirmarFaltantes(new Set(), ['202710|1']);
  assert.deepEqual(a.cerrar, []);
  const b = confirmarFaltantes(new Set(['202710|1']), ['202710|1']);
  assert.deepEqual(b.cerrar, ['202710|1']);
});

// ── Modo calma (2026-12-30) ──────────────────────────────────────────────────
const HORA = 3_600_000;

test('calma: hacen falta 400 lecturas seguidas sin cambios y 24 h desde el último', () => {
  const t0 = 1_800_000_000_000;
  let e = { sin: 0, uc: t0 };
  for (let i = 0; i < CALMA.lecturas; i++) e = anotarCalma(e, false, t0 + i);
  assert.equal(enCalma(e, t0 + 23 * HORA), false);                       // aún hubo un cambio hace < 24 h
  assert.equal(enCalma(e, t0 + 24 * HORA), true);
  assert.equal(enCalma({ sin: CALMA.lecturas - 1, uc: 0 }, t0), false);  // le falta una lectura
  assert.equal(enCalma({ sin: CALMA.lecturas, uc: 0 }, t0), true);       // sin memoria de ningún cambio
  assert.equal(enCalma(null, t0), false);
});

test('calma: el primer cambio la termina en el acto', () => {
  const t0 = 1_800_000_000_000;
  const e = anotarCalma({ sin: 5000, uc: t0 - 90 * HORA }, true, t0);
  assert.deepEqual(e, { sin: 0, uc: t0 });
  assert.equal(enCalma(e, t0), false);
});

test('calma: todas las materias por igual; vigiladas cada hora; sin secciones, como siempre', () => {
  for (const c of ['critica', 'activa', 'agotada', 'nuevaSeccion', 'caza', 'periodica', 'holgada']) {
    assert.equal(intervaloRelectura(c, { sinCambios: 7, speed: 0.5, calma: true }), CALMA.cada, c);
  }
  assert.equal(intervaloRelectura('vigilada', { sinCambios: 7, speed: 0.5, calma: true }), CALMA.vigilada);
  assert.equal(
    intervaloRelectura('sinSecciones', { sinCambios: 7, speed: 0.5, calma: true }),
    intervaloRelectura('sinSecciones', { sinCambios: 7, speed: 0.5 }),
  );
  // El doctor llama «aviso» a un catálogo con menos del 85 % leído en 8 h: la vuelta tiene que caber.
  assert.ok(CALMA.cada < 8);
});

/**
 * Simula una parte del catálogo como la real del 30-dic (643 materias) al ritmo que hoy deja la UASD
 * (~190 lecturas por hora), con las mismas funciones que usa el ETL. `cambia(i, t)`: ¿se movió la materia
 * `i` desde su lectura anterior? Devuelve la edad máxima y cuántas pasan de 24 h.
 */
function simular({ horas, conCalma, cambia = () => false }) {
  const cupos = [...Array(218).fill(3), ...Array(77).fill(8), ...Array(18).fill(0), ...Array(121).fill(15), ...Array(209).fill(40)];
  const m = cupos.map((c, i) => ({ i, c, t: -((i * 37) % 60) * HORA, n: 9, vigilada: i < 7 }));
  let e = { sin: 0, uc: -400 * HORA }, lecturas = 0, entro = null, salio = null;
  const paso = HORA / 190;
  for (let t = 0; t < horas * HORA; t += paso) {
    const calma = conCalma && enCalma(e, t);
    let mejor = null, atraso = 1;
    for (const x of m) {
      const clase = claseRelectura({ minAbierta: x.c > 0 ? x.c : Infinity, hayLlena: x.c === 0, vigilada: x.vigilada });
      const a = (t - x.t) / HORA / intervaloRelectura(clase, { sinCambios: x.n, speed: 0.5, calma });
      if (a >= atraso) { atraso = a; mejor = x; }
    }
    if (!mejor) continue; // nada vencido: descansa
    const cambio = cambia(mejor.i, t);
    e = anotarCalma(e, cambio, t);
    mejor.t = t; mejor.n = cambio ? 0 : mejor.n + 1; lecturas++;
    const hoy = conCalma && enCalma(e, t);
    if (hoy && entro === null) entro = t / HORA;
    if (!hoy && entro !== null && salio === null) salio = t / HORA;
  }
  const edades = m.map((x) => horas - x.t / HORA);
  return { max: Math.max(...edades), viejas: edades.filter((h) => h > 24).length, lecturas, entro, salio };
}

test('calma: con todo quieto, ninguna materia pasa de 5 h (antes, cientos con días)', () => {
  const antes = simular({ horas: 72, conCalma: false });
  const ahora = simular({ horas: 72, conCalma: true });
  assert.ok(antes.viejas > 100, `antes ${antes.viejas}`);
  assert.equal(ahora.viejas, 0);
  assert.ok(ahora.max <= 5, `máxima ${ahora.max.toFixed(1)} h`);
  assert.ok(ahora.entro < 3, `entra a las ${ahora.entro} h`);
  assert.ok(ahora.lecturas <= antes.lecturas);   // nunca pide más a la UASD
});

test('calma: si abre la prórroga, sale de la calma en minutos', () => {
  const abre = 30; // hora en que se abre: desde ahí cambia 1 de cada 10 materias entre lecturas
  const r = simular({ horas: 36, conCalma: true, cambia: (i, t) => t >= abre * HORA && i % 10 === 3 });
  assert.ok(r.salio !== null && r.salio - abre < 0.5, `salió a las ${r.salio} h`);
});

// ── Apertura de la selección y ritmo sostenido (2026-12-30) ──────────────────
test('apertura: el 11 de enero manda la selección desde el primer minuto, sin esperar a ver un cambio', () => {
  const quieta = { sin: 9000, uc: 0 };
  const abre = Date.parse('2027-01-11T00:00:00-04:00');
  assert.ok(APERTURAS.includes(abre));
  assert.equal(enCalma(quieta, abre - 3 * HORA), true);    // la víspera sigue en calma
  assert.equal(enCalma(quieta, abre - 2 * HORA), false);
  assert.equal(enCalma(quieta, abre), false);
  assert.equal(enCalma(quieta, abre + 47 * HORA), false);
  assert.equal(enCalma(quieta, abre + 48 * HORA), true);   // si no se movió nada, vuelve sola
  assert.equal(enApertura(Date.now(), []), false);
});

test('ritmo sostenido: con el tope en 5 no se prueba nada más rápido, y tras un freno se vuelve al 5', () => {
  const ahora = 1_800_000_000_000;
  let r = ritmoInicial({ nivel: 5, t: ahora - 60_000, umbral: 5, umbralHasta: ahora + HORA, umbralHoras: 168 }, { tope: 5, ahora });
  assert.equal(r.nivel, 5);
  const sano = { intentadas: 12, ok: 12, frenos: 0, bloqueos: 0 };
  for (let i = 0; i < 500; i++) {                          // semanas de lotes sanos, también cuando el veto ya caducó
    r = ajustarRitmo(r, sano, { tope: 5, ahora: ahora + i * HORA }).ritmo;
    assert.equal(r.nivel, 5);
  }
  r = ajustarRitmo(r, { intentadas: 3, ok: 0, frenos: 3, bloqueos: 0 }, { tope: 5, ahora: ahora + 501 * HORA }).ritmo;
  assert.equal(r.nivel, 6);
  for (let i = 0; i < 3; i++) r = ajustarRitmo(r, sano, { tope: 5, ahora: ahora + 502 * HORA }).ritmo;
  assert.equal(r.nivel, 5);
});

test('el turno de GitHub arranca con ese tope', () => {
  const yml = readFileSync(new URL('../../.github/workflows/cupos-uasd.yml', import.meta.url), 'utf8');
  assert.match(yml, /RITMO_TOPE: '5'/);
});
