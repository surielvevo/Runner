// Secciones que la UASD da en dos o más reuniones (2026-12-08).
//
// La UASD devuelve UNA fila por reunión con el MISMO NRC (p. ej. LU 08 a 10 y MI 10 a 12). Antes nos
// quedábamos con la última y el otro día se perdía: los estudiantes lo reportaban («son dos días a la
// semana», «no veo los otros días de la materia»). Medido en la base: 601 de 1.033 secciones de
// materias de 4 h teóricas mostraban menos horas de las que tiene la materia (110 de 111 en las de 5 h).
//
// Regla (pura, sin red; pruebas en pruebas/reuniones.test.mjs):
//  · Una sola reunión (o filas idénticas): la fila de siempre, sin tocar nada.
//  · Varias reuniones a la MISMA hora: se juntan los días en el formato de siempre («MAJU»), así las
//    pantallas y el horario visual las leen sin cambios. `horarios` queda nulo.
//  · Varias reuniones a horas DISTINTAS: `horario`/`dias`/`aula` = la primera de la semana (una
//    reunión real, para las pantallas de siempre) y `horarios` = todas, en orden de la semana.
//  · Días en un formato que no se entiende: como antes (la última fila), para no inventar nada.
// Cupos, profesor y demás datos salen de la ÚLTIMA fila, como siempre (dato más reciente).

export const DIAS_SEMANA = ['LU', 'MA', 'MI', 'JU', 'VI', 'SA', 'DO'];

/** «LUMI» → ['LU','MI']; null si no son códigos de día de 2 letras. */
export function diasEnOrden(dias) {
  const d = String(dias ?? '').toUpperCase().replace(/[\s,]+/g, '');
  if (!d || d.length % 2 !== 0) return null;
  const partes = d.match(/.{2}/g) || [];
  if (!partes.every((p) => DIAS_SEMANA.includes(p))) return null;
  return DIAS_SEMANA.filter((x) => partes.includes(x));
}

const inicio = (horario) => {
  const m = String(horario ?? '').match(/(\d{1,2})/);
  return m ? parseInt(m[1], 10) : 99;
};

/** Une las filas (ya mapeadas) de UN mismo NRC, en orden de llegada. */
export function unirFilasNrc(filas) {
  const base = { ...filas[filas.length - 1], horarios: null };
  if (filas.length < 2) return base;

  const vistas = new Map();
  for (const f of filas) {
    const dias = String(f.dias ?? '').trim();
    const horario = String(f.horario ?? '').trim();
    if (!dias || !horario) continue;
    const k = `${dias.toUpperCase()}|${horario}`;
    if (!vistas.has(k)) {
      vistas.set(k, { dias, horario, aula: f.aula || null, edificio: f.edificio || null });
    }
  }
  const reuniones = [...vistas.values()];
  if (reuniones.length === 1 && (!String(base.dias ?? '').trim() || !String(base.horario ?? '').trim())) {
    const [r] = reuniones;   // la última fila venía sin día/hora y otra sí los trae: se usan esos
    return { ...base, dias: r.dias, horario: r.horario, aula: r.aula ?? base.aula, edificio: r.edificio ?? base.edificio };
  }
  if (reuniones.length < 2) return base;

  const conDias = reuniones.map((r) => ({ ...r, lista: diasEnOrden(r.dias) }));
  if (conDias.some((r) => !r.lista || !r.lista.length)) return base;

  if (new Set(reuniones.map((r) => r.horario)).size === 1) {
    const todos = DIAS_SEMANA.filter((d) => conDias.some((r) => r.lista.includes(d)));
    return { ...base, dias: todos.join('') };
  }

  conDias.sort((a, b) =>
    DIAS_SEMANA.indexOf(a.lista[0]) - DIAS_SEMANA.indexOf(b.lista[0]) || inicio(a.horario) - inicio(b.horario));
  const primera = conDias[0];
  return {
    ...base,
    dias: primera.dias,
    horario: primera.horario,
    aula: primera.aula ?? base.aula,
    edificio: primera.edificio ?? base.edificio,
    horarios: conDias.map(({ dias, horario, aula, edificio }) => ({ dias, horario, aula, edificio })),
  };
}

/** Filas mapeadas de la UASD → una por «periodo|nrc», con sus reuniones unidas (orden de llegada). */
export function unirPorNrc(filas) {
  const grupos = new Map();
  for (const f of filas) {
    const k = `${f.periodo}|${f.nrc}`;
    if (!grupos.has(k)) grupos.set(k, []);
    grupos.get(k).push(f);
  }
  return [...grupos.values()].map(unirFilasNrc);
}
