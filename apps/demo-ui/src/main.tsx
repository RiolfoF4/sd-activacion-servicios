import { createRoot } from 'react-dom/client';
import App from './App';
import './index.css';

// Sin StrictMode a propósito: en desarrollo monta los efectos dos veces y el
// gateway de la API registraría dos conexiones WebSocket por pestaña, lo que
// ensucia los logs durante la demo.
createRoot(document.getElementById('root')!).render(<App />);
