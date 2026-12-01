const STORAGE_KEY = 'poc.activations.v1';

// La API no tiene un endpoint de listado: la UI guarda los ids de las
// activaciones que creó este navegador y pide cada detalle con GET. Así la
// lista sobrevive a un refresh sin agregar backend.
export function loadTrackedIds(): string[] {
  try {
    const raw = localStorage.getItem(STORAGE_KEY);
    if (!raw) return [];

    const parsed: unknown = JSON.parse(raw);
    if (!Array.isArray(parsed)) return [];

    return parsed.filter((id): id is string => typeof id === 'string');
  } catch {
    // localStorage puede no estar disponible (modo privado, cuota, etc.).
    return [];
  }
}

export function saveTrackedIds(ids: string[]): void {
  try {
    localStorage.setItem(STORAGE_KEY, JSON.stringify(ids));
  } catch {
    // Si no se puede guardar, la demo sigue funcionando en memoria.
  }
}
