import logging
import sqlite3
import os
import json
import asyncio
import traceback
import shutil
import schedule
import threading
import time
from datetime import datetime, timedelta
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import Application, CommandHandler, CallbackQueryHandler, ContextTypes, MessageHandler, filters
from functools import lru_cache
from typing import Dict, Any
from collections import defaultdict
from contextlib import contextmanager
from flask import Flask, render_template_string, jsonify

# =============================================
# 🚀 CONFIGURACIÓN OPTIMIZADA PARA RENDER
# =============================================

# Configuración para Render
class RenderConfig:
    # En Render, el puerto viene desde variable de entorno
    PORT = int(os.environ.get('PORT', 5000))
    
    # Configuración de base de datos para sistema efímero
    DATABASE_PATH = os.environ.get('DATABASE_PATH', './')
    
    # Optimizar para uso mínimo de memoria
    CACHE_SIZE = int(os.environ.get('CACHE_SIZE', 50))
    MAX_CONTENT_PER_USER = int(os.environ.get('MAX_CONTENT_PER_USER', 5))  # Reducido para gratis
    
    # Intervalos optimizados
    BACKUP_INTERVAL = 86400  # 24 horas en lugar de 1 hora
    MAINTENANCE_INTERVAL = 43200  # 12 horas
    
    # Timeouts para evitar caídas
    REQUEST_TIMEOUT = 30
    POLLING_TIMEOUT = 60

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass  # Si no hay dotenv, usamos valores por defecto

# 🔧 Configuración centralizada
class Config:
    # Tokens y IDs desde variables de entorno
    BOT_TOKEN = os.getenv("BOT_TOKEN", "8206208848:AAHdPiYMdcEBZHKnR6yyJzO4EU97df_B3Uo")
    GROUP_DB = int(os.getenv("GROUP_DB", -1003219087760))
    PROMOTION_CHANNELS = [int(channel) for channel in os.getenv("PROMOTION_CHANNELS", "-1003457847746").split(",")]
    
    # Proyecto
    PROJECT_NAME = "MediaCenter ᴊ.ᴇ"
    OWNER_USERNAME = os.getenv("OWNER_USERNAME", "@JEnmanuelR")
    OWNER_ID = int(os.getenv("OWNER_ID", 6041621939))
    
    # Límites y configuraciones
    MAX_CONTENT_PER_USER = int(os.getenv("MAX_CONTENT_PER_USER", 5))  # Reducido para Render
    REQUEST_COOLDOWN = int(os.getenv("REQUEST_COOLDOWN", 30))
    BACKUP_INTERVAL = int(os.getenv("BACKUP_INTERVAL", 86400))  # 24 horas
    
    # Donaciones desde variables de entorno
    DONATION_WALLETS = {
        'btc': {
            'address': os.getenv("BTC_ADDRESS", '1QArjA84e82JMzUfNwvzzZwRbgYCuR7VLk'),
            'min': 0.0001,
            'currency': 'BTC'
        },
        'eth': {
            'address': os.getenv("ETH_ADDRESS", '0xa979c6fec6bc62ba61ed00516601f9ff79af51db'),
            'min': 0.005,
            'currency': 'ETH (ERC20)'
        },
        'usdt_bep20': {
            'address': os.getenv("USDT_BEP20_ADDRESS", '0xa979c6fec6bc62ba61ed00516601f9ff79af51db'),
            'min': 1,
            'currency': 'USDT (BEP20)'
        },
        'usdt_trc20': {
            'address': os.getenv("USDT_TRC20_ADDRESS", 'TV82XjiTscSW2hyoQ5uiHftDpDmsiwyijZ'),
            'min': 5,
            'currency': 'USDT (TRC20)'
        },
        'usdt_erc20': {
            'address': os.getenv("USDT_ERC20_ADDRESS", '0xa979c6fec6bc62ba61ed00516601f9ff79af51db'),
            'min': 5,
            'currency': 'USDT (ERC20)'
        }
    }
    
    TELEGRAM_STARS_USERNAME = os.getenv("TELEGRAM_STARS_USERNAME", "JEnmanuelR")

# =============================================
# 🔧 CACHÉ OPTIMIZADO PARA RENDER
# =============================================

class RenderCacheManager:
    def __init__(self):
        self.max_size = RenderConfig.CACHE_SIZE
        self._content_cache = {}
        self._access_count = {}
    
    def get_cached_content(self, codigo: str) -> Dict[str, Any]:
        """Cache optimizado con límite de tamaño"""
        # Si excede el tamaño máximo, eliminar menos accedidos
        if len(self._content_cache) >= self.max_size:
            self._clean_old_cache()
        
        if codigo in self._content_cache:
            self._access_count[codigo] = self._access_count.get(codigo, 0) + 1
            return self._content_cache[codigo]
        
        # Buscar en base de datos
        content = self._fetch_from_database(codigo)
        if content:
            self._content_cache[codigo] = content
            self._access_count[codigo] = 1
        
        return content or {}
    
    def _clean_old_cache(self):
        """Limpiar elementos menos usados del cache"""
        if not self._access_count:
            return
        
        # Encontrar los 10% menos usados
        items_to_remove = sorted(self._access_count.items(), key=lambda x: x[1])[:max(1, len(self._access_count)//10)]
        
        for codigo, _ in items_to_remove:
            if codigo in self._content_cache:
                del self._content_cache[codigo]
            if codigo in self._access_count:
                del self._access_count[codigo]
    
    def _fetch_from_database(self, codigo: str):
        """Buscar contenido directamente en base de datos"""
        try:
            with database_connection('contenidos.db') as conn:
                c = conn.cursor()
                c.execute('''SELECT codigo, nombre, descripcion, tipo, file_id_portada, 
                                    file_type_portada, file_id_contenido, file_type_contenido
                             FROM contenidos WHERE codigo=?''', (codigo,))
                row = c.fetchone()
                if row:
                    columns = [column[0] for column in c.description]
                    return dict(zip(columns, row))
                return {}
        except Exception as e:
            logging.error(f"Error fetching content {codigo}: {e}")
            return {}
    
    def invalidate_content_cache(self, codigo: str = None):
        """Invalidar cache cuando se modifica contenido"""
        if codigo:
            if codigo in self._content_cache:
                del self._content_cache[codigo]
            if codigo in self._access_count:
                del self._access_count[codigo]
        else:
            self._content_cache.clear()
            self._access_count.clear()

# Instancia global del caché optimizado
cache_manager = RenderCacheManager()

# =============================================
# ⏱ SISTEMA DE RATE LIMITING
# =============================================

class RateLimiter:
    def __init__(self):
        self.user_requests = defaultdict(list)
    
    def is_limited(self, user_id: int, limit: int = 5, window: int = 3600) -> bool:  # Reducido a 5
        """Verificar si usuario excede límite de solicitudes"""
        now = datetime.now()
        user_requests = self.user_requests[user_id]
        
        # Limpiar requests antiguos
        user_requests[:] = [req_time for req_time in user_requests 
                           if now - req_time < timedelta(seconds=window)]
        
        if len(user_requests) >= limit:
            return True
        
        user_requests.append(now)
        return False

# Instancia global del rate limiter
rate_limiter = RateLimiter()

# =============================================
# 💾 SISTEMA DE BACKUP PARA RENDER (Solo Logs)
# =============================================

class RenderBackupManager:
    def __init__(self):
        self.databases = ['contenidos.db', 'usuarios.db', 'donaciones.db', 'canales.db']
    
    def create_backup(self):
        """En Render gratis, solo creamos logs de backup"""
        try:
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            
            backup_info = {
                'timestamp': timestamp,
                'databases': {}
            }
            
            for db_file in self.databases:
                if os.path.exists(db_file):
                    file_size = os.path.getsize(db_file)
                    backup_info['databases'][db_file] = {
                        'size': file_size,
                        'exists': True
                    }
                else:
                    backup_info['databases'][db_file] = {
                        'size': 0,
                        'exists': False
                    }
            
            # Solo logging, no creamos archivos físicos
            logging.info(f"Backup simulado: {json.dumps(backup_info, indent=2)}")
            
            # Enviar estadísticas por si queremos monitoreo externo
            self._send_backup_stats(backup_info)
            
            return True
        except Exception as e:
            logging.error(f"Error en backup simulado: {e}")
            return False
    
    def _send_backup_stats(self, backup_info):
        """Enviar estadísticas de backup (podría integrarse con servicio externo)"""
        total_size = sum(info['size'] for info in backup_info['databases'].values())
        db_count = sum(1 for info in backup_info['databases'].values() if info['exists'])
        
        logging.info(f"📊 Estadísticas Backup: {db_count} DBs, {total_size} bytes total")

def start_backup_scheduler():
    """Iniciar scheduler de backups optimizado para Render"""
    def run_scheduler():
        schedule.every().day.at("02:00").do(RenderBackupManager().create_backup)
        
        while True:
            schedule.run_pending()
            time.sleep(3600)  # Verificar cada hora
    
    thread = threading.Thread(target=run_scheduler, daemon=True)
    thread.start()
    logging.info("Programador de backups iniciado (optimizado para Render)")

# =============================================
# 🗃 MANEJO MEJORADO DE BASE DE DATOS
# =============================================

@contextmanager
def database_connection(db_file: str):
    """Context manager para manejo automático de conexiones"""
    conn = None
    try:
        conn = sqlite3.connect(db_file)
        # Optimizaciones para Render
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        yield conn
    except sqlite3.Error as e:
        logging.error(f"Database error in {db_file}: {e}\n{traceback.format_exc()}")
        raise
    finally:
        if conn:
            conn.close()

def init_databases_render():
    """Inicialización optimizada para Render"""
    databases = ['contenidos.db', 'usuarios.db', 'donaciones.db', 'canales.db']
    
    for db_file in databases:
        try:
            # Verificar si la base de datos existe, si no, crear estructura mínima
            if not os.path.exists(db_file):
                logging.info(f"Creando base de datos: {db_file}")
                
                if db_file == 'contenidos.db':
                    with database_connection(db_file) as conn:
                        c = conn.cursor()
                        c.execute('''CREATE TABLE contenidos
                                 (codigo TEXT PRIMARY KEY, 
                                  nombre TEXT,
                                  descripcion TEXT,
                                  tipo TEXT,
                                  file_id_portada TEXT,
                                  file_type_portada TEXT,
                                  file_id_contenido TEXT,
                                  file_type_contenido TEXT,
                                  descripcion_contenido TEXT,
                                  fecha_creacion TIMESTAMP DEFAULT CURRENT_TIMESTAMP)''')
                        conn.commit()
                
                elif db_file == 'usuarios.db':
                    with database_connection(db_file) as conn:
                        c = conn.cursor()
                        c.execute('''CREATE TABLE user_stats
                                 (user_id INTEGER PRIMARY KEY,
                                  username TEXT,
                                  first_name TEXT,
                                  last_name TEXT,
                                  start_count INTEGER DEFAULT 0,
                                  content_requests INTEGER DEFAULT 0,
                                  first_seen TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                                  last_seen TIMESTAMP DEFAULT CURRENT_TIMESTAMP)''')
                        conn.commit()
                
                elif db_file == 'donaciones.db':
                    with database_connection(db_file) as conn:
                        c = conn.cursor()
                        c.execute('''CREATE TABLE donations
                                 (id INTEGER PRIMARY KEY AUTOINCREMENT,
                                  user_id INTEGER,
                                  username TEXT,
                                  first_name TEXT,
                                  amount REAL DEFAULT NULL,
                                  currency TEXT DEFAULT NULL,
                                  transaction_hash TEXT DEFAULT NULL,
                                  status TEXT DEFAULT 'pending',
                                  notification_sent BOOLEAN DEFAULT FALSE,
                                  fecha TIMESTAMP DEFAULT CURRENT_TIMESTAMP)''')
                        conn.commit()
                
                elif db_file == 'canales.db':
                    with database_connection(db_file) as conn:
                        c = conn.cursor()
                        c.execute('''CREATE TABLE promotion_channels
                                 (channel_id INTEGER PRIMARY KEY,
                                  channel_name TEXT,
                                  channel_username TEXT,
                                  invite_link TEXT,
                                  added_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP)''')
                        conn.commit()
                
            # Aplicar optimizaciones básicas
            with database_connection(db_file) as conn:
                conn.execute("PRAGMA optimize")
                conn.commit()
                
        except Exception as e:
            logging.warning(f"Error inicializando {db_file}: {e}")
            # En Render, si falla una BD, continuamos con las demás

    logging.info("Bases de datos inicializadas para Render")
    return True

def optimize_databases():
    """Agregar índices y optimizaciones a las bases de datos"""
    
    try:
        # Contenidos - Índices para búsquedas frecuentes
        with database_connection('contenidos.db') as conn:
            c = conn.cursor()
            c.execute("CREATE INDEX IF NOT EXISTS idx_codigo ON contenidos(codigo)")
            c.execute("CREATE INDEX IF NOT EXISTS idx_tipo ON contenidos(tipo)")
            conn.commit()
        
        # Usuarios - Índices para estadísticas
        with database_connection('usuarios.db') as conn:
            c = conn.cursor()
            c.execute("CREATE INDEX IF NOT EXISTS idx_user_seen ON user_stats(last_seen)")
            conn.commit()
        
        logging.info("Bases de datos optimizadas con índices")
        return True
    except Exception as e:
        logging.error(f"Error optimizando bases de datos: {e}")
        return False

# =============================================
# 🌐 SERVIDOR WEB OPTIMIZADO PARA RENDER
# =============================================

app = Flask(__name__)

@app.route('/')
def home():
    return render_template_string('''
        <!DOCTYPE html>
        <html>
        <head>
            <title>MediaCenter Bot - Render</title>
            <meta name="viewport" content="width=device-width, initial-scale=1.0">
            <style>
                body { font-family: Arial, sans-serif; margin: 40px; text-align: center; background: #f0f2f5; }
                .container { max-width: 800px; margin: 0 auto; background: white; padding: 30px; border-radius: 10px; box-shadow: 0 2px 10px rgba(0,0,0,0.1); }
                .status { color: #22c55e; font-weight: bold; font-size: 1.2em; }
                .info { background: #e8f4fd; padding: 15px; border-radius: 5px; margin: 20px 0; }
            </style>
        </head>
        <body>
            <div class="container">
                <h1>🤖 MediaCenter Bot</h1>
                <p class="status">✅ Bot funcionando en Render</p>
                
                <div class="info">
                    <h3>📊 Estado del Sistema</h3>
                    <p>El bot está activo y procesando solicitudes de Telegram.</p>
                    <p><strong>Plan:</strong> Render Gratuito</p>
                    <p><strong>Optimizado para:</strong> Uso eficiente de memoria</p>
                </div>
                
                <p><a href="/health">Ver Health Check</a> | <a href="/stats">Estadísticas</a></p>
                <p><small>MediaCenter ᴊ.ᴇ - Desplegado en Render</small></p>
            </div>
        </body>
        </html>
    ''')

@app.route('/health')
def health():
    """Endpoint de health check para Render"""
    health_status = {
        'status': 'healthy',
        'timestamp': datetime.now().isoformat(),
        'service': 'MediaCenter Bot',
        'version': '1.0-render'
    }
    
    # Verificar bases de datos básicas
    try:
        databases = ['contenidos.db', 'usuarios.db']
        for db in databases:
            if os.path.exists(db):
                size = os.path.getsize(db)
                health_status[f'db_{db}'] = f'ok ({size} bytes)'
            else:
                health_status[f'db_{db}'] = 'not_found'
    except Exception as e:
        health_status['db_check_error'] = str(e)
    
    return jsonify(health_status)

@app.route('/stats')
def stats():
    """Endpoint de estadísticas simplificadas"""
    try:
        stats_data = {
            'timestamp': datetime.now().isoformat(),
            'databases': {}
        }
        
        for db_file in ['contenidos.db', 'usuarios.db', 'donaciones.db', 'canales.db']:
            if os.path.exists(db_file):
                stats_data['databases'][db_file] = {
                    'size': os.path.getsize(db_file),
                    'modified': datetime.fromtimestamp(os.path.getmtime(db_file)).isoformat()
                }
        
        return jsonify(stats_data)
    except Exception as e:
        return jsonify({'error': str(e)}), 500

def run_flask_server():
    """Ejecutar servidor Flask optimizado"""
    app.run(
        host='0.0.0.0', 
        port=RenderConfig.PORT, 
        debug=False, 
        threaded=True
    )

# =============================================
# 🔧 SISTEMA DE MANTENIMIENTO AUTOMÁTICO
# =============================================

async def maintenance_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Comando de mantenimiento del sistema optimizado para Render"""
    if not await es_administrador(update.effective_user.id):
        await update.message.reply_text("❌ _No tienes permisos de administrador_", parse_mode='Markdown')
        return
    
    maintenance_text = "*🔧 MANTENIMIENTO DEL SISTEMA (Render)*\n\n"
    
    # Optimizar bases de datos
    try:
        optimize_databases()
        maintenance_text += "✅ *Bases de datos optimizadas*\n"
    except Exception as e:
        maintenance_text += f"❌ *Error optimizando BD:* {e}\n"
    
    # Crear backup
    try:
        backup_manager = RenderBackupManager()
        if backup_manager.create_backup():
            maintenance_text += "✅ *Backup simulado creado*\n"
        else:
            maintenance_text += "❌ *Error creando backup*\n"
    except Exception as e:
        maintenance_text += f"❌ *Error en backup:* {e}\n"
    
    # Limpiar cache
    try:
        cache_manager.invalidate_content_cache()
        maintenance_text += "✅ *Cache limpiado*\n"
    except Exception as e:
        maintenance_text += f"❌ *Error limpiando cache:* {e}\n"
    
    # Vacuum en bases de datos (solo si es necesario)
    try:
        db_sizes = {}
        for db_file in ['contenidos.db', 'usuarios.db']:
            if os.path.exists(db_file):
                original_size = os.path.getsize(db_file)
                with database_connection(db_file) as conn:
                    conn.execute("VACUUM")
                new_size = os.path.getsize(db_file)
                db_sizes[db_file] = (original_size, new_size)
        
        if db_sizes:
            maintenance_text += "✅ *Espacio liberado (VACUUM)*\n"
            for db_file, (original, new) in db_sizes.items():
                savings = original - new
                if savings > 0:
                    maintenance_text += f"   📁 {db_file}: {savings} bytes liberados\n"
    except Exception as e:
        maintenance_text += f"❌ *Error en VACUUM:* {e}\n"
    
    # Limpiar rate limiting
    try:
        rate_limiter.user_requests.clear()
        maintenance_text += "✅ *Rate limiting reseteado*\n"
    except Exception as e:
        maintenance_text += f"❌ *Error limpiando rate limiting:* {e}\n"
    
    await update.message.reply_text(maintenance_text, parse_mode='Markdown')

# =============================================
# 💖 MEJORAS EN EL SISTEMA DE DONACIONES
# =============================================

async def send_donation_reminder(context: ContextTypes.DEFAULT_TYPE):
    """Recordatorio automático de donaciones a usuarios inactivos - Optimizado"""
    try:
        with database_connection('usuarios.db') as conn:
            c = conn.cursor()
            # Usuarios activos que no han donado (limitar a 50 para no sobrecargar)
            c.execute('''SELECT user_id, username, first_name 
                         FROM user_stats 
                         WHERE last_seen > datetime('now', '-30 days')
                         AND user_id NOT IN (SELECT DISTINCT user_id FROM donations)
                         LIMIT 50''')  # Límite para Render
            potential_donors = c.fetchall()
        
        sent_count = 0
        for user_id, username, first_name in potential_donors:
            try:
                reminder_text = f"""
👋 ¡Hola {first_name}!

¿Sabías que puedes apoyar {Config.PROJECT_NAME} con una donación? 
Tu contribución ayuda a mantener el proyecto activo.

💖 Cada donación es muy apreciada.

Usa /donar para ver las opciones disponibles.
                """
                await context.bot.send_message(chat_id=user_id, text=reminder_text)
                sent_count += 1
                # Esperar entre mensajes para no sobrecargar
                await asyncio.sleep(2)  # Aumentado a 2 segundos
            except Exception as e:
                logging.error(f"Error enviando recordatorio a {user_id}: {e}")
        
        logging.info(f"Recordatorios de donación enviados: {sent_count}")
    
    except Exception as e:
        logging.error(f"Error en send_donation_reminder: {e}")

# =============================================
# 🔧 FUNCIONES AUXILIARES ACTUALIZADAS
# =============================================

def generar_codigo():
    import random
    letras = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
    numeros = "0123456789"
    return f"{random.choice(letras)}{random.choice(numeros)}{random.choice(numeros)}{random.choice(numeros)}"

async def es_administrador(user_id):
    admins = [Config.OWNER_ID]  # Tu ID
    return user_id in admins

async def verificar_permisos_bot(context):
    """Verificar que el bot tenga permisos en los grupos/canales - Optimizado"""
    try:
        # Verificar solo el grupo principal para ahorrar requests
        chat_member = await context.bot.get_chat_member(Config.GROUP_DB, context.bot.id)
        if chat_member.status not in ['administrator', 'creator']:
            return False, "El bot no es administrador en el grupo base"
        
        return True, "OK"
    except Exception as e:
        return False, f"Error verificando permisos: {e}"

async def get_bot_statistics():
    """Obtener estadísticas del bot optimizadas"""
    try:
        with database_connection('contenidos.db') as conn:
            c = conn.cursor()
            
            c.execute("SELECT COUNT(*) FROM contenidos")
            total = c.fetchone()[0]
            
            c.execute("SELECT COUNT(*) FROM contenidos WHERE file_id_contenido IS NOT NULL")
            completos = c.fetchone()[0]
            
            c.execute("SELECT COUNT(*) FROM contenidos WHERE file_id_contenido IS NULL")
            incompletos = c.fetchone()[0]
            
            return {
                'total': total,
                'completos': completos,
                'incompletos': incompletos,
                'portadas': total  # Asumimos que todos tienen portada
            }
    except Exception as e:
        logging.error(f"Error en get_bot_statistics: {e}")
        return {
            'total': 0,
            'completos': 0,
            'incompletos': 0,
            'portadas': 0
        }

# =============================================
# 👥 SISTEMA DE ESTADÍSTICAS DE USUARIO ACTUALIZADO
# =============================================

async def track_user_start(user_id: int, username: str, first_name: str, last_name: str):
    """Registrar cuando un usuario inicia el bot - Optimizado"""
    try:
        with database_connection('usuarios.db') as conn:
            c = conn.cursor()
            
            c.execute('''INSERT OR REPLACE INTO user_stats 
                         (user_id, username, first_name, last_name, start_count, last_seen) 
                         VALUES (?, ?, ?, ?, 
                         COALESCE((SELECT start_count FROM user_stats WHERE user_id = ?), 0) + 1,
                         CURRENT_TIMESTAMP)''',
                      (user_id, username, first_name, last_name, user_id))
    except Exception as e:
        logging.error(f"Error en track_user_start: {e}")

async def track_content_delivery(user_id: int, codigo_contenido: str):
    """Registrar cuando se envía contenido a un usuario - Optimizado"""
    try:
        with database_connection('usuarios.db') as conn:
            c = conn.cursor()
            
            # Registrar entrega de contenido
            c.execute('''INSERT INTO content_delivery (user_id, codigo_contenido) VALUES (?, ?)''',
                      (user_id, codigo_contenido))
            
            # Actualizar contador de usuario
            c.execute('''UPDATE user_stats 
                         SET content_requests = content_requests + 1, last_seen = CURRENT_TIMESTAMP 
                         WHERE user_id = ?''', (user_id,))
    except Exception as e:
        logging.error(f"Error en track_content_delivery: {e}")

async def get_user_statistics():
    """Obtener estadísticas detalladas de usuarios - Optimizado"""
    try:
        with database_connection('usuarios.db') as conn:
            c = conn.cursor()
            
            # Usuarios totales
            c.execute("SELECT COUNT(*) FROM user_stats")
            total_users = c.fetchone()[0]
            
            # Usuarios activos (últimos 30 días)
            c.execute("SELECT COUNT(*) FROM user_stats WHERE last_seen > datetime('now', '-30 days')")
            active_users = c.fetchone()[0]
            
            # Nuevos usuarios (hoy)
            c.execute("SELECT COUNT(*) FROM user_stats WHERE first_seen > datetime('now', '-1 day')")
            new_users_today = c.fetchone()[0]
            
            # Total de entregas de contenido
            c.execute("SELECT COUNT(*) FROM content_delivery")
            total_deliveries = c.fetchone()[0]
            
            return {
                'total_users': total_users,
                'active_users': active_users,
                'new_users_today': new_users_today,
                'total_deliveries': total_deliveries,
                'deliveries_today': new_users_today,  # Simplificado
                'popular_content': [],  # Simplificado para ahorrar recursos
                'top_users': []  # Simplificado para ahorrar recursos
            }
    except Exception as e:
        logging.error(f"Error en get_user_statistics: {e}")
        return {
            'total_users': 0,
            'active_users': 0,
            'new_users_today': 0,
            'total_deliveries': 0,
            'deliveries_today': 0,
            'popular_content': [],
            'top_users': []
        }

# =============================================
# 💰 SISTEMA DE DONACIONES MEJORADO ACTUALIZADO
# =============================================

async def track_donation(user_id: int, username: str, first_name: str):
    """Registrar intención de donación - Optimizado"""
    try:
        with database_connection('donaciones.db') as conn:
            c = conn.cursor()
            
            c.execute('''INSERT INTO donations (user_id, username, first_name, status) 
                         VALUES (?, ?, ?, 'pending')''',
                      (user_id, username, first_name))
            
        logging.info(f"Donación registrada para usuario {user_id}")
    except Exception as e:
        logging.error(f"Error en track_donation: {e}")

async def send_donation_notification(context, user_info):
    """Enviar notificación de donación al administrador - Optimizado"""
    notification_text = f"""
🎉 *POSIBLE DONACIÓN RECIBIDA*

👤 *Donante:* {user_info['first_name']} {f"(@{user_info['username']})" if user_info.get('username') else ''}
🆔 *ID:* `{user_info['id']}`
📅 *Fecha:* {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}

⚠️ *Verifica las wallets para confirmar la transacción.*
    """
    
    try:
        await context.bot.send_message(
            chat_id=Config.OWNER_ID,
            text=notification_text,
            parse_mode='Markdown'
        )
        return True
    except Exception as e:
        logging.error(f"Error enviando notificación de donación: {e}")
        return False

async def get_donation_statistics():
    """Obtener estadísticas de donaciones - Optimizado"""
    try:
        with database_connection('donaciones.db') as conn:
            c = conn.cursor()
            
            # Verificar si la tabla existe
            c.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='donations'")
            table_exists = c.fetchone()
            
            if not table_exists:
                return {
                    'total_donations': 0,
                    'unique_donors': 0,
                    'donations_today': 0,
                    'donations_month': 0,
                    'top_donors': [],
                    'donations_by_currency': []
                }
            
            # Total de donaciones (intenciones)
            c.execute("SELECT COUNT(*) FROM donations")
            total_donations = c.fetchone()[0]
            
            # Donaciones únicas (por usuario)
            c.execute("SELECT COUNT(DISTINCT user_id) FROM donations")
            unique_donors = c.fetchone()[0]
            
            return {
                'total_donations': total_donations,
                'unique_donors': unique_donors,
                'donations_today': 0,  # Simplificado
                'donations_month': 0,  # Simplificado
                'top_donors': [],  # Simplificado
                'donations_by_currency': []  # Simplificado
            }
            
    except Exception as e:
        logging.error(f"Error en get_donation_statistics: {e}")
        return {
            'total_donations': 0,
            'unique_donors': 0,
            'donations_today': 0,
            'donations_month': 0,
            'top_donors': [],
            'donations_by_currency': []
        }

# =============================================
# 📢 FUNCIONES DE CANALES ACTUALIZADAS
# =============================================

def get_promotion_channels():
    """Obtener lista de canales de promoción - Optimizado"""
    try:
        with database_connection('canales.db') as conn:
            c = conn.cursor()
            c.execute("SELECT channel_id, channel_name, channel_username, invite_link FROM promotion_channels")
            channels = c.fetchall()
            return channels
    except Exception as e:
        logging.error(f"Error en get_promotion_channels: {e}")
        return []

def add_promotion_channel(channel_id, channel_name=None, channel_username=None, invite_link=None):
    """Agregar un canal a la lista de promoción - Optimizado"""
    try:
        with database_connection('canales.db') as conn:
            c = conn.cursor()
            c.execute('''INSERT OR REPLACE INTO promotion_channels 
                         (channel_id, channel_name, channel_username, invite_link) 
                         VALUES (?, ?, ?, ?)''', 
                      (channel_id, channel_name, channel_username, invite_link))
            return True
    except Exception as e:
        logging.error(f"Error agregando canal: {e}")
        return False

def remove_promotion_channel(channel_id):
    """Eliminar un canal de la lista de promoción - Optimizado"""
    try:
        with database_connection('canales.db') as conn:
            c = conn.cursor()
            c.execute("DELETE FROM promotion_channels WHERE channel_id = ?", (channel_id,))
            return True
    except Exception as e:
        logging.error(f"Error eliminando canal: {e}")
        return False

async def get_channel_info(context, channel_id):
    """Obtener información del canal - Optimizado"""
    try:
        chat = await context.bot.get_chat(channel_id)
        channel_name = chat.title
        channel_username = f"@{chat.username}" if chat.username else None
        
        # Intentar obtener el enlace de invitación (más rápido)
        invite_link = None
        try:
            chat_invite = await context.bot.create_chat_invite_link(chat.id, creates_join_request=False)
            invite_link = chat_invite.invite_link
        except Exception:
            pass  # Si falla, continuamos sin enlace
        
        return {
            'name': channel_name,
            'username': channel_username,
            'invite_link': invite_link,
            'success': True
        }
    except Exception as e:
        logging.error(f"Error obteniendo información del canal {channel_id}: {e}")
        return {
            'name': None,
            'username': None,
            'invite_link': None,
            'success': False,
            'error': str(e)
        }

# =============================================
# 🎬 COMANDOS PRINCIPALES DEL BOT ACTUALIZADOS
# =============================================

async def start_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Comando start optimizado para Render"""
    user = update.effective_user
    user_id = user.id
    
    # Registrar el inicio del usuario
    await track_user_start(user_id, user.username, user.first_name, user.last_name)
    
    # Si viene con parámetro para ver contenido
    if context.args and context.args[0].startswith('ver_'):
        codigo = context.args[0].split('_')[1]
        await enviar_contenido_completo(update, codigo, context)
        return
    
    # Mensaje de bienvenida optimizado
    welcome_text = f"""
*🎬 Bienvenido a {Config.PROJECT_NAME}*

¡Hola! Soy tu asistente para contenido exclusivo.
    """
    
    # Crear teclado interactivo
    keyboard = [
        [InlineKeyboardButton("🤯 ¿CÓMO FUNCIONA? ⁉️", callback_data="how_it_works")],
        [InlineKeyboardButton("⭐️ Canales Principales 💫", callback_data="main_channels")],
        [
            InlineKeyboardButton("💫 J.E Projects 💫", url="https://t.me/JEProjects"),
            InlineKeyboardButton("➕ Más", callback_data="more_options")
        ],
    ]
    
    # Si es administrador, agregar panel admin
    if await es_administrador(user_id):
        keyboard.append([InlineKeyboardButton("👨‍💼 Panel de Administrador", callback_data="admin_panel")])
    
    reply_markup = InlineKeyboardMarkup(keyboard)
    
    await update.message.reply_text(welcome_text, reply_markup=reply_markup, parse_mode='Markdown')

async def donar_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Comando directo para donaciones - Optimizado"""
    user = update.effective_user
    await track_user_start(user.id, user.username, user.first_name, user.last_name)
    
    # Mostrar primer paso de donaciones
    await show_donation_intro(update, context)

async def show_donation_intro(update, context):
    """Mostrar introducción a donaciones optimizado"""
    donation_intro_text = f"""
*💖 Donaciones*

¡Apreciamos mucho tu interés en apoyar nuestro proyecto!

*{Config.PROJECT_NAME}* es un proyecto *completamente gratuito*.

*¿Por qué considerar donar?*
• 🛠️ *Ayudas a cubrir costos de servidores*
• 🤖 *Contribuyes al mantenimiento del bot*

*Métodos de pago disponibles:*
• 💰 *Criptomonedas* 
• ⭐ *Estrellas de Telegram*

*Cada donación es enormemente apreciada.*

*¿Quieres donar? Toca "Donar Ahora"* ⤵️
    """
    
    keyboard = [
        [InlineKeyboardButton("🩸 Donar Ahora ✅", callback_data="donate_now")],
        [
            InlineKeyboardButton("🔙 Volver", callback_data="more_options"),
            InlineKeyboardButton("🏠 Menú", callback_data="main_menu")
        ]
    ]
    
    reply_markup = InlineKeyboardMarkup(keyboard)
    
    if hasattr(update, 'message'):
        await update.message.reply_text(donation_intro_text, reply_markup=reply_markup, parse_mode='Markdown')
    else:
        await update.edit_message_text(donation_intro_text, reply_markup=reply_markup, parse_mode='Markdown')

async def show_donation_methods(query, context):
    """Mostrar métodos de pago optimizado"""
    donation_methods_text = f"""
*💖 ¡Agradecemos tu interés en apoyar nuestro proyecto!*

*🎯 MÉTODOS DE PAGO DISPONIBLES:*

*💰 CRIPTOMONEDAS:*

*• BTC:* _Mínimo: 0.0001 BTC_ ⤵️
`{Config.DONATION_WALLETS['btc']['address']}`

*• ETH (ERC20):* _Mínimo: 0.005 ETH_ ⤵️
`{Config.DONATION_WALLETS['eth']['address']}`

*• USDT (BEP20):* _Mínimo: 1 USDT_ ⤵️
`{Config.DONATION_WALLETS['usdt_bep20']['address']}`

*• USDT (TRC20):* _Mínimo: 5 USDT_ ⤵️
`{Config.DONATION_WALLETS['usdt_trc20']['address']}`

*⭐ ESTRELLAS DE TELEGRAM:*
• _Envía estrellas a:_ @{Config.TELEGRAM_STARS_USERNAME}

*📝 INSTRUCCIONES:*
1. Realiza tu donación 
2. Presiona *"✅ Ya Doné. Gracias 🫂"*
3. ¡Listo! Tu apoyo será verificado

*¡Cada donación es enormemente apreciada!* ✨
    """
    
    keyboard = [
        [InlineKeyboardButton("✅ Ya Doné. Gracias 🫂", callback_data="confirm_donation")],
        [
            InlineKeyboardButton("🔙 Atrás", callback_data="donations"),
            InlineKeyboardButton("🏠 Menú", callback_data="main_menu")
        ]
    ]
    
    reply_markup = InlineKeyboardMarkup(keyboard)
    await query.edit_message_text(donation_methods_text, reply_markup=reply_markup, parse_mode='Markdown')

async def show_donation_confirmation(query, context, user_info):
    """Mostrar confirmación de donación optimizado"""
    donation_confirmation_text = f"""
*✨ ¡GRACIAS POR TU GENEROSIDAD!*

Tu intención de donación ha sido registrada. 
*Cada contribución nos ayuda a seguir mejorando.*

*🕒 Qué sigue:*
• Verificaremos la transacción
• Tu apoyo será reconocido
• ¡Seguiremos trabajando para ofrecerte el mejor contenido!

*💫 Tu contribución hace la diferencia*

Si tienes algún comprobante o pregunta, no dudes en contactarnos.

*¡Gracias por ser parte de esta comunidad!* 🫂
    """
    
    # Registrar en la base de datos
    await track_donation(user_info['id'], user_info['username'], user_info['first_name'])
    
    # Notificar al administrador
    notification_sent = await send_donation_notification(context, user_info)
    
    keyboard = [
        [InlineKeyboardButton("📞 Contactar Administrador", url=f"https://t.me/{Config.OWNER_USERNAME[1:]}")],
        [
            InlineKeyboardButton("🔙 Volver", callback_data="more_options"),
            InlineKeyboardButton("🏠 Menú", callback_data="main_menu")
        ]
    ]
    
    reply_markup = InlineKeyboardMarkup(keyboard)
    await query.edit_message_text(donation_confirmation_text, reply_markup=reply_markup, parse_mode='Markdown')

# =============================================
# 🗑️ COMANDOS: ELIMINAR CONTENIDO ACTUALIZADO
# =============================================

async def eliminar_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Eliminar contenido por código - Optimizado"""
    if not await es_administrador(update.effective_user.id):
        await update.message.reply_text("❌ _No tienes permisos de administrador_", parse_mode='Markdown')
        return
    
    if not context.args:
        await update.message.reply_text(
            "*🗑 ELIMINAR CONTENIDO*\n\n"
            "*Uso:* `/eliminar CODIGO`\n\n"
            "*Ejemplo:* `/eliminar A123`\n\n"
            "*⚠️ Advertencia:* Esta acción eliminará permanentemente el contenido.",
            parse_mode='Markdown'
        )
        return
    
    codigo = context.args[0].upper()
    
    # Verificar si el código existe
    try:
        with database_connection('contenidos.db') as conn:
            c = conn.cursor()
            c.execute("SELECT nombre FROM contenidos WHERE codigo = ?", (codigo,))
            contenido = c.fetchone()
            
            if not contenido:
                await update.message.reply_text(f"❌ _No se encontró contenido con el código `{codigo}`_", parse_mode='Markdown')
                return
            
            nombre = contenido[0]
            
            # Eliminar el contenido
            c.execute("DELETE FROM contenidos WHERE codigo = ?", (codigo,))
            
        # Invalidar cache
        cache_manager.invalidate_content_cache(codigo)
        
        mensaje_exito = (
            f"*✅ CONTENIDO ELIMINADO EXITOSAMENTE*\n\n"
            f"*🔖 Código:* `{codigo}`\n"
            f"*📝 Nombre:* _{nombre}_\n\n"
            f"*🗑 El contenido ha sido eliminado permanentemente.*"
        )
        
        await update.message.reply_text(mensaje_exito, parse_mode='Markdown')
        
    except Exception as e:
        await update.message.reply_text(f"❌ _Error al eliminar el contenido: {str(e)}_", parse_mode='Markdown')

# =============================================
# 📢 COMANDOS: CONFIGURACIÓN DE CANALES ACTUALIZADO
# =============================================

async def confi_canales_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Configurar canales de promoción - Optimizado"""
    if not await es_administrador(update.effective_user.id):
        await update.message.reply_text("❌ _No tienes permisos de administrador_", parse_mode='Markdown')
        return
    
    if not context.args:
        await mostrar_canales_ayuda(update)
        return
    
    subcomando = context.args[0].lower()
    
    if subcomando == "listar":
        await listar_canales_command(update, context)
    elif subcomando == "agregar" and len(context.args) >= 2:
        await agregar_canal_command(update, context)
    elif subcomando == "eliminar" and len(context.args) >= 2:
        await eliminar_canal_command(update, context)
    else:
        await mostrar_canales_ayuda(update)

async def mostrar_canales_ayuda(update):
    """Mostrar ayuda para configuración de canales - Optimizado"""
    ayuda_texto = (
        "*📢 CONFIGURACIÓN DE CANALES DE PROMOCIÓN*\n\n"
        "*Comandos disponibles:*\n\n"
        "• `/confi_canales listar` - Mostrar canales actuales\n"
        "• `/confi_canales agregar ID_CANAL` - Agregar nuevo canal\n"
        "• `/confi_canales eliminar ID_CANAL` - Eliminar canal\n\n"
        "*Ejemplos:*\n"
        "`/confi_canales agregar -1001234567890`\n"
        "`/confi_canales eliminar -1001234567890`\n\n"
        "*💡 Nota:* Los ID de canal deben ser números negativos"
    )
    await update.message.reply_text(ayuda_texto, parse_mode='Markdown')

async def listar_canales_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Listar canales de promoción - Optimizado"""
    canales = get_promotion_channels()
    
    if not canales:
        await update.message.reply_text("*📭 No hay canales de promoción configurados*", parse_mode='Markdown')
        return
    
    mensaje = "*📋 CANALES DE PROMOCIÓN CONFIGURADOS:*\n\n"
    
    for i, (channel_id, channel_name, channel_username, invite_link) in enumerate(canales, 1):
        nombre_display = channel_name or "Sin nombre"
        username_display = channel_username or "Sin username"
        
        mensaje += f"*{i}. 🆔 ID:* `{channel_id}`\n"
        mensaje += f"   *📢 Nombre:* {nombre_display}\n"
        mensaje += f"   *👤 Username:* {username_display}\n\n"
    
    mensaje += f"*📊 Total:* {len(canales)} canal(es)"
    
    await update.message.reply_text(mensaje, parse_mode='Markdown')

async def agregar_canal_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Agregar un nuevo canal - Optimizado"""
    try:
        channel_id = int(context.args[1])
    except ValueError:
        await update.message.reply_text("❌ _El ID del canal debe ser un número válido_", parse_mode='Markdown')
        return
    
    # Verificar que el ID sea negativo (canal de Telegram)
    if channel_id >= 0:
        await update.message.reply_text(
            "❌ _El ID del canal debe ser un número negativo (ej: -1001234567890)_", 
            parse_mode='Markdown'
        )
        return
    
    # Verificar si el canal ya existe
    canales_actuales = get_promotion_channels()
    canales_ids = [canal[0] for canal in canales_actuales]
    
    if channel_id in canales_ids:
        await update.message.reply_text(
            f"❌ _El canal `{channel_id}` ya está en la lista_", 
            parse_mode='Markdown'
        )
        return
    
    # Obtener información del canal automáticamente
    await update.message.reply_text("*🔄 Obteniendo información del canal...*", parse_mode='Markdown')
    
    channel_info = await get_channel_info(context, channel_id)
    
    if not channel_info['success']:
        await update.message.reply_text(
            f"❌ _Error al obtener información del canal: {channel_info['error']}_\n\n"
            f"_Asegúrate de que el bot sea administrador del canal._",
            parse_mode='Markdown'
        )
        return
    
    # Agregar el canal con la información obtenida
    if add_promotion_channel(
        channel_id, 
        channel_info['name'], 
        channel_info['username'], 
        channel_info['invite_link']
    ):
        mensaje_exito = (
            f"*✅ CANAL AGREGADO EXITOSAMENTE*\n\n"
            f"*🆔 ID del Canal:* `{channel_id}`\n"
            f"*📢 Nombre:* {channel_info['name']}\n"
            f"*👤 Username:* {channel_info['username'] or 'No disponible'}\n\n"
            f"*📝 Las próximas publicaciones se enviarán también a este canal.*"
        )
        await update.message.reply_text(mensaje_exito, parse_mode='Markdown')
    else:
        await update.message.reply_text("❌ _Error al agregar el canal a la base de datos_", parse_mode='Markdown')

async def eliminar_canal_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Eliminar un canal de promoción - Optimizado"""
    try:
        channel_id = int(context.args[1])
    except ValueError:
        await update.message.reply_text("❌ _El ID del canal debe ser un número válido_", parse_mode='Markdown')
        return
    
    # Verificar que el canal existe
    canales_actuales = get_promotion_channels()
    canales_ids = [canal[0] for canal in canales_actuales]
    
    if channel_id not in canales_ids:
        await update.message.reply_text(
            f"❌ _El canal `{channel_id}` no está en la lista_", 
            parse_mode='Markdown'
        )
        return
    
    # Eliminar el canal
    if remove_promotion_channel(channel_id):
        mensaje_exito = (
            f"*✅ CANAL ELIMINADO EXITOSAMENTE*\n\n"
            f"*🆔 ID del Canal:* `{channel_id}`\n\n"
            f"*📝 Las próximas publicaciones NO se enviarán a este canal.*"
        )
        await update.message.reply_text(mensaje_exito, parse_mode='Markdown')
    else:
        await update.message.reply_text("❌ _Error al eliminar el canal de la base de datos_", parse_mode='Markdown')

# =============================================
# 🔄 ENVÍO DE CONTENIDO MEJORADO CON CACHÉ Y RATE LIMITING
# =============================================

async def enviar_contenido_completo(update: Update, codigo: str, context: ContextTypes.DEFAULT_TYPE):
    """Enviar contenido optimizado para Render"""
    user_id = update.effective_user.id
    
    # Verificar rate limiting
    if rate_limiter.is_limited(user_id, limit=Config.MAX_CONTENT_PER_USER, window=3600):
        await update.message.reply_text(
            "⏳ Has alcanzado el límite de solicitudes. Por favor espera 1 hora.",
            parse_mode='Markdown'
        )
        return
    
    # Intentar obtener del caché primero
    cached_content = cache_manager.get_cached_content(codigo)
    
    if cached_content:
        # Usar datos del caché
        nombre = cached_content['nombre']
        descripcion_portada = cached_content['descripcion']
        file_id_portada = cached_content['file_id_portada']
        file_type_portada = cached_content['file_type_portada']
        file_id_contenido = cached_content['file_id_contenido']
        file_type_contenido = cached_content['file_type_contenido']
        descripcion_contenido = cached_content['descripcion_contenido']
    else:
        # Consultar base de datos
        try:
            with database_connection('contenidos.db') as conn:
                c = conn.cursor()
                c.execute('''SELECT nombre, descripcion, file_id_portada, file_type_portada, 
                                    file_id_contenido, file_type_contenido, descripcion_contenido 
                             FROM contenidos WHERE codigo=?''', (codigo,))
                contenido = c.fetchone()
                
            if not contenido or not contenido[1]:
                await update.message.reply_text("❌ _Contenido no disponible o código inválido_", parse_mode='Markdown')
                return
            
            nombre, descripcion_portada, file_id_portada, file_type_portada, file_id_contenido, file_type_contenido, descripcion_contenido = contenido
            
        except Exception as e:
            logging.error(f"Error accediendo a base de datos: {e}")
            await update.message.reply_text("❌ _Error al acceder al contenido_", parse_mode='Markdown')
            return
    
    try:
        # Registrar la entrega de contenido
        await track_content_delivery(user_id, codigo)
        
        # Enviar portada y contenido
        if file_id_portada and file_type_portada:
            if file_type_portada == "photo":
                await context.bot.send_photo(
                    chat_id=user_id,
                    photo=file_id_portada,
                    caption=descripcion_portada
                )
            elif file_type_portada == "video":
                await context.bot.send_video(
                    chat_id=user_id,
                    video=file_id_portada,
                    caption=descripcion_portada
                )
        
        if file_id_contenido and file_type_contenido:
            if file_type_contenido == "video":
                await context.bot.send_video(
                    chat_id=user_id,
                    video=file_id_contenido,
                    caption=descripcion_contenido
                )
            elif file_type_contenido == "document":
                await context.bot.send_document(
                    chat_id=user_id,
                    document=file_id_contenido,
                    caption=descripcion_contenido
                )
        
    except Exception as e:
        logging.error(f"Error enviando contenido a usuario: {e}")
        await context.bot.send_message(
            chat_id=user_id,
            text="❌ _Error al enviar el contenido. Intenta más tarde._",
            parse_mode='Markdown'
        )

# =============================================
# 🎛️ PANEL DE ADMINISTRACIÓN ACTUALIZADO
# =============================================

async def show_admin_panel(query, context):
    """Panel de administración optimizado para Render"""
    try:
        bot_stats = await get_bot_statistics()
        user_stats = await get_user_statistics()
        donation_stats = await get_donation_statistics()
        canales = get_promotion_channels()
        
        admin_text = f"""
*👨‍💼 PANEL DE ADMINISTRADOR - {Config.PROJECT_NAME} (Render)*

*📊 Estadísticas de Contenido:*
• `Total de contenidos:` {bot_stats['total']}
• `Contenidos completos:` {bot_stats['completos']}
• `Contenidos sin archivo:` {bot_stats['incompletos']}

*👥 Estadísticas de Usuarios:*
• `Usuarios totales:` {user_stats['total_users']}
• `Usuarios activos (30 días):` {user_stats['active_users']}
• `Nuevos hoy:` {user_stats['new_users_today']}
• `Total de entregas:` {user_stats['total_deliveries']}

*💖 Estadísticas de Donaciones:*
• `Total de donaciones:` {donation_stats['total_donations']}
• `Donantes únicos:` {donation_stats['unique_donors']}

*📢 Canales de Promoción:* {len(canales)} canal(es)

*🛠 COMANDOS DE ADMINISTRACIÓN:*

*📝 GESTIÓN DE CONTENIDO:*
`/agregar Nombre` - Agregar nueva portada
`/agregararchivo CODIGO` - Asociar archivo a contenido  
`/publicar CODIGO` - Publicar en canales
`/listar` - Listar contenidos
`/eliminar CODIGO` - ELIMINAR contenido

*⚙️ CONFIGURACIÓN:*
`/confi_canales listar` - Listar canales
`/confi_canales agregar ID` - Agregar canal
`/confi_canales eliminar ID` - Eliminar canal
`/mantenimiento` - Mantenimiento del sistema

*📊 ESTADÍSTICAS:*
`/estadisticas` - Estadísticas generales
        """
        
        keyboard = [
            [InlineKeyboardButton("📋 Listar Contenidos", callback_data="list_contents")],
            [InlineKeyboardButton("📊 Estadísticas", callback_data="detailed_stats")],
            [InlineKeyboardButton("👥 Usuarios", callback_data="user_stats")],
            [InlineKeyboardButton("💖 Donaciones", callback_data="donation_stats")],
            [InlineKeyboardButton("📢 Canales", callback_data="manage_channels")],
            [InlineKeyboardButton("🔄 Actualizar", callback_data="admin_panel")],
            [InlineKeyboardButton("🏠 Menú", callback_data="main_menu")]
        ]
        
        reply_markup = InlineKeyboardMarkup(keyboard)
        await query.edit_message_text(admin_text, reply_markup=reply_markup, parse_mode='Markdown')
        
    except Exception as e:
        logging.error(f"Error en show_admin_panel: {e}")
        error_text = f"""
*❌ Error al cargar panel de administración*

_Detalle del error:_ `{str(e)}`
        """
        
        keyboard = [
            [InlineKeyboardButton("🔄 Reintentar", callback_data="admin_panel")],
            [InlineKeyboardButton("🏠 Menú", callback_data="main_menu")]
        ]
        
        reply_markup = InlineKeyboardMarkup(keyboard)
        await query.edit_message_text(error_text, reply_markup=reply_markup, parse_mode='Markdown')

# =============================================
# 📝 COMANDOS DE ADMINISTRACIÓN ACTUALIZADOS
# =============================================

async def agregar_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Agregar PORTADA optimizado para Render"""
    if not await es_administrador(update.effective_user.id):
        await update.message.reply_text("❌ _No tienes permisos de administrador_", parse_mode='Markdown')
        return
    
    permisos_ok, mensaje_permisos = await verificar_permisos_bot(context)
    if not permisos_ok:
        await update.message.reply_text(f"❌ {mensaje_permisos}")
        return
    
    if not update.message.reply_to_message:
        await update.message.reply_text(
            "*📝 Para agregar PORTADA, debes RESPONDER a un mensaje que contenga:*\n\n"
            "1. _La imagen/portada de la película/serie_\n"
            "2. _La descripción en el pie de foto_\n\n"
            "*Y usar:* `/agregar Nombre del Contenido`",
            parse_mode='Markdown'
        )
        return
    
    if not context.args:
        await update.message.reply_text("❌ _Debes proporcionar un nombre. Ejemplo:_ `/agregar Avengers Endgame`", parse_mode='Markdown')
        return
    
    nombre_contenido = ' '.join(context.args)
    codigo = generar_codigo()
    
    replied_message = update.message.reply_to_message
    file_id_portada = None
    file_type_portada = None
    
    descripcion_original = replied_message.caption or ""
    
    if replied_message.photo:
        file_id_portada = replied_message.photo[-1].file_id
        file_type_portada = "photo"
    elif replied_message.video:
        file_id_portada = replied_message.video.file_id
        file_type_portada = "video"
    elif replied_message.document:
        file_id_portada = replied_message.document.file_id
        file_type_portada = "document"
    else:
        await update.message.reply_text("❌ _El mensaje debe contener una imagen, video o documento para la portada_", parse_mode='Markdown')
        return
    
    try:
        with database_connection('contenidos.db') as conn:
            c = conn.cursor()
            
            c.execute("SELECT codigo FROM contenidos WHERE codigo=?", (codigo,))
            if c.fetchone():
                codigo = generar_codigo()
            
            c.execute('''INSERT INTO contenidos 
                         (codigo, nombre, descripcion, file_id_portada, file_type_portada, tipo) 
                         VALUES (?, ?, ?, ?, ?, 'pelicula')''', 
                      (codigo, nombre_contenido, descripcion_original, file_id_portada, file_type_portada))
        
        # Invalidar cache
        cache_manager.invalidate_content_cache()
        
        await update.message.reply_text(
            f"*✅ PORTADA agregada exitosamente!*\n\n"
            f"*📝 Nombre:* _{nombre_contenido}_\n"
            f"*🔖 Código:* `{codigo}`\n"
            f"*🖼 Tipo portada:* `{file_type_portada}`\n\n"
            f"*📎 Ahora agrega el CONTENIDO real respondiendo a un archivo con:*\n"
            f"`/agregararchivo {codigo}`",
            parse_mode='Markdown'
        )
        
    except Exception as e:
        logging.error(f"Error en agregar_command: {e}")
        await update.message.reply_text("❌ _Error al agregar el contenido a la base de datos_", parse_mode='Markdown')

async def agregar_archivo_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Agregar el CONTENIDO REAL optimizado para Render"""
    if not await es_administrador(update.effective_user.id):
        await update.message.reply_text("❌ _No tienes permisos_", parse_mode='Markdown')
        return
    
    if not update.message.reply_to_message:
        await update.message.reply_text("❌ _Debes responder al mensaje que contiene el ARCHIVO DE CONTENIDO real_", parse_mode='Markdown')
        return
    
    if not context.args:
        await update.message.reply_text("❌ _Uso:_ `/agregararchivo CODIGO`", parse_mode='Markdown')
        return
    
    codigo = context.args[0].upper()
    
    try:
        with database_connection('contenidos.db') as conn:
            c = conn.cursor()
            c.execute("SELECT nombre FROM contenidos WHERE codigo=?", (codigo,))
            contenido = c.fetchone()
            
            if not contenido:
                await update.message.reply_text("❌ _Código no encontrado. Usa /agregar primero._", parse_mode='Markdown')
                return
            
            nombre = contenido[0]
            
        replied_message = update.message.reply_to_message
        file_id_contenido = None
        file_type_contenido = None
        descripcion_contenido = replied_message.caption or ""
        
        if replied_message.video:
            file_id_contenido = replied_message.video.file_id
            file_type_contenido = "video"
        elif replied_message.document:
            file_id_contenido = replied_message.document.file_id
            file_type_contenido = "document"
        elif replied_message.audio:
            file_id_contenido = replied_message.audio.file_id
            file_type_contenido = "audio"
        else:
            await update.message.reply_text("❌ _El mensaje debe contener un video, documento o audio para el contenido_", parse_mode='Markdown')
            return
        
        with database_connection('contenidos.db') as conn:
            c = conn.cursor()
            c.execute('''UPDATE contenidos 
                         SET file_id_contenido=?, file_type_contenido=?, descripcion_contenido=?
                         WHERE codigo=?''', 
                      (file_id_contenido, file_type_contenido, descripcion_contenido, codigo))
        
        # Invalidar cache
        cache_manager.invalidate_content_cache(codigo)
        
        await update.message.reply_text(
            f"*✅ CONTENIDO asociado exitosamente!*\n\n"
            f"*🎬 Contenido:* _{nombre}_\n"
            f"*🔖 Código:* `{codigo}`\n"
            f"*📦 Tipo contenido:* `{file_type_contenido}`\n\n"
            f"*📤 Para publicar la PORTADA en el canal:*\n"
            f"`/publicar {codigo}`",
            parse_mode='Markdown'
        )
        
    except Exception as e:
        logging.error(f"Error en agregar_archivo_command: {e}")
        await update.message.reply_text("❌ _Error al asociar el contenido_", parse_mode='Markdown')

async def publicar_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Publicar solo la PORTADA optimizado para Render"""
    if not await es_administrador(update.effective_user.id):
        await update.message.reply_text("❌ _No tienes permisos_", parse_mode='Markdown')
        return
    
    if not context.args:
        await update.message.reply_text("*📤 Uso:* `/publicar CODIGO`", parse_mode='Markdown')
        return
    
    codigo = context.args[0].upper()
    
    try:
        with database_connection('contenidos.db') as conn:
            c = conn.cursor()
            c.execute("SELECT nombre, descripcion, file_id_portada, file_type_portada, file_id_contenido FROM contenidos WHERE codigo=?", (codigo,))
            contenido = c.fetchone()
        
        if not contenido:
            await update.message.reply_text("❌ _Código no encontrado_", parse_mode='Markdown')
            return
        
        nombre, descripcion, file_id_portada, file_type_portada, file_id_contenido = contenido
        
        if not file_id_portada:
            await update.message.reply_text("❌ _Este código no tiene PORTADA asociada_", parse_mode='Markdown')
            return
        
        if not file_id_contenido:
            await update.message.reply_text("⚠️ _Este código no tiene CONTENIDO asociado. Los usuarios no recibirán nada al presionar Ver._", parse_mode='Markdown')
        
        bot_username = (await context.bot.get_me()).username
        keyboard = [[InlineKeyboardButton("🎬 Ver Ahora", url=f"https://t.me/{bot_username}?start=ver_{codigo}")]]
        reply_markup = InlineKeyboardMarkup(keyboard)
        
        success_count = 0
        canales = get_promotion_channels()
        
        if not canales:
            await update.message.reply_text("❌ _No hay canales de promoción configurados. Usa `/confi_canales agregar ID_CANAL`_", parse_mode='Markdown')
            return
        
        for canal_id, canal_nombre, canal_username, invite_link in canales:
            try:
                nombre_canal = canal_nombre or f"canal {canal_id}"
                
                if file_type_portada == "photo":
                    await context.bot.send_photo(
                        chat_id=canal_id,
                        photo=file_id_portada,
                        caption=descripcion,
                        reply_markup=reply_markup
                    )
                elif file_type_portada == "video":
                    await context.bot.send_video(
                        chat_id=canal_id,
                        video=file_id_portada,
                        caption=descripcion,
                        reply_markup=reply_markup
                    )
                
                success_count += 1
                logging.info(f"Contenido {codigo} publicado en {nombre_canal}")
                
            except Exception as e:
                logging.error(f"Error publicando en {canal_id}: {e}")
        
        await update.message.reply_text(f"*✅ PORTADA publicada en {success_count} de {len(canales)} canales*", parse_mode='Markdown')
        
    except Exception as e:
        logging.error(f"Error en publicar_command: {e}")
        await update.message.reply_text("❌ _Error al publicar el contenido_", parse_mode='Markdown')

# =============================================
# 📊 COMANDOS DE ESTADÍSTICAS ACTUALIZADOS
# =============================================

async def stats_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Comando para ver estadísticas optimizado"""
    if not await es_administrador(update.effective_user.id):
        await update.message.reply_text("❌ _No tienes permisos de administrador_", parse_mode='Markdown')
        return
    
    stats = await get_bot_statistics()
    
    completitud = (stats['completos']/stats['total']*100) if stats['total'] > 0 else 0
    
    stats_text = f"""
*📈 ESTADÍSTICAS DETALLADAS - {Config.PROJECT_NAME}*

*Resumen General:*
• `Total de contenidos:` {stats['total']}
• `Contenidos completos:` {stats['completos']}
• `Contenidos incompletos:` {stats['incompletos']}

*Porcentajes:*
• `Completitud:` {completitud:.1f}%

*Recomendaciones:*
{'✅ *Todo está al día*' if stats['incompletos'] == 0 else f'⚠️ *Hay {stats["incompletos"]} contenidos sin archivo asociado*'}
    """
    
    await update.message.reply_text(stats_text, parse_mode='Markdown')

async def diagnostic_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Comando de diagnóstico optimizado para Render"""
    if not await es_administrador(update.effective_user.id):
        await update.message.reply_text("❌ _No tienes permisos de administrador_", parse_mode='Markdown')
        return
    
    diagnostic_text = "*🔧 DIAGNÓSTICO DE SISTEMA (Render)*\n\n"
    
    # Verificar cada base de datos
    databases = [
        ('contenidos.db', 'Contenidos'),
        ('usuarios.db', 'Usuarios'),
        ('donaciones.db', 'Donaciones'),
        ('canales.db', 'Canales')
    ]
    
    for db_file, db_name in databases:
        try:
            if os.path.exists(db_file):
                file_size = os.path.getsize(db_file)
                diagnostic_text += f"*✅ {db_name}:* {file_size} bytes\n"
            else:
                diagnostic_text += f"*❌ {db_name}:* No encontrado\n"
                
        except Exception as e:
            diagnostic_text += f"*❌ Error en {db_name}:* `{str(e)}`\n"
    
    # Información del sistema
    diagnostic_text += f"\n*🌐 Servidor Web:* Activo en puerto {RenderConfig.PORT}"
    diagnostic_text += f"\n*🔧 Cache:* {len(cache_manager._content_cache)} elementos"
    
    await update.message.reply_text(diagnostic_text, parse_mode='Markdown')

async def reset_db_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Comando para resetear bases de datos optimizado"""
    if not await es_administrador(update.effective_user.id):
        await update.message.reply_text("❌ _No tienes permisos_", parse_mode='Markdown')
        return
    
    try:
        init_databases_render()
        cache_manager.invalidate_content_cache()
        await update.message.reply_text("✅ _Bases de datos reinicializadas correctamente_", parse_mode='Markdown')
    except Exception as e:
        await update.message.reply_text(f"❌ _Error al reinicializar las bases de datos: {e}_", parse_mode='Markdown')

# =============================================
# 🔄 MANEJADOR DE BOTONES ACTUALIZADO
# =============================================

async def button_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Manejar clicks en botones inline - Optimizado"""
    query = update.callback_query
    await query.answer()
    
    user_id = query.from_user.id
    data = query.data
    
    try:
        if data == "how_it_works":
            how_text = """
*🤯 ¿CÓMO FUNCIONA? ⁉️*

1️⃣ *Visita uno de nuestros canales de películas*

2️⃣ *Encuentra contenido que te interese*

3️⃣ *Presiona* "🎬 *Ver Ahora*"

4️⃣ *¡Disfruta del contenido!*
            """
            keyboard = [[InlineKeyboardButton("🏠 Menú", callback_data="main_menu")]]
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.edit_message_text(how_text, reply_markup=reply_markup, parse_mode='Markdown')
        
        elif data == "main_channels":
            canales = get_promotion_channels()
            
            if not canales:
                channels_text = "*⭐️ Canales Principales 💫*\n\n_No hay canales configurados actualmente._"
                keyboard = [[InlineKeyboardButton("🏠 Menú", callback_data="main_menu")]]
            else:
                channels_text = "*⭐️ Canales Principales 💫*\n\n_Selecciona uno de nuestros canales:_"
                keyboard = []
                
                for channel_id, channel_name, channel_username, invite_link in canales:
                    if invite_link:
                        url = invite_link
                    elif channel_username:
                        url = f"https://t.me/{channel_username[1:]}"  # Quitar el @
                    else:
                        continue
                    
                    display_name = channel_name or f"Canal {channel_id}"
                    keyboard.append([InlineKeyboardButton(f"🎬 {display_name}", url=url)])
                
                keyboard.append([InlineKeyboardButton("🏠 Menú", callback_data="main_menu")])
            
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.edit_message_text(channels_text, reply_markup=reply_markup, parse_mode='Markdown')
        
        elif data == "more_options":
            more_text = "*🔍 Más Opciones*\n\n_Selecciona una opción:_"
            
            keyboard = [
                [InlineKeyboardButton("🤝 Quiero ser colaborador", callback_data="collaborator_info")],
                [InlineKeyboardButton("💖 Donaciones", callback_data="donations")],
                [InlineKeyboardButton("ℹ️ Acerca del Proyecto", callback_data="about_project")],
                [InlineKeyboardButton("🏠 Menú", callback_data="main_menu")]
            ]
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.edit_message_text(more_text, reply_markup=reply_markup, parse_mode='Markdown')
        
        elif data == "collaborator_info":
            collaborator_text = """
*🤝 Quiero ser colaborador*

¡Excelente! Nos encanta que quieras formar parte de nuestro proyecto.

*¿Qué es un colaborador?*
_Un colaborador es alguien que contribuye regularmente con contenido de calidad._

*Proceso:*
1. Contacta al administrador
2. Muestra tu interés
3. Proporciona ejemplos de contenido

*¿Estás listo para unirte? ¡Contáctanos!*
            """
            keyboard = [
                [InlineKeyboardButton("📞 Contactar Administrador", url=f"https://t.me/{Config.OWNER_USERNAME[1:]}")],
                [
                    InlineKeyboardButton("🔙 Volver", callback_data="more_options"),
                    InlineKeyboardButton("🏠 Menú", callback_data="main_menu")
                ]
            ]
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.edit_message_text(collaborator_text, reply_markup=reply_markup, parse_mode='Markdown')
        
        elif data == "donations":
            await show_donation_intro(query, context)
        
        elif data == "donate_now":
            await show_donation_methods(query, context)
        
        elif data == "about_project":
            about_text = f"""
*ℹ️ Acerca del Proyecto*

*{Config.PROJECT_NAME}* está en _pleno desarrollo y crecimiento_.

_Este sistema está diseñado específicamente para evitar que censuren nuestros canales por copyright._

*Tecnología:* `Python + Telegram Bot + SQLite`
*Despliegue:* `Render (Gratuito)`
            """
            keyboard = [[
                InlineKeyboardButton("🔙 Volver", callback_data="more_options"),
                InlineKeyboardButton("🏠 Menú", callback_data="main_menu")
            ]]
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.edit_message_text(about_text, reply_markup=reply_markup, parse_mode='Markdown')
        
        elif data == "admin_panel":
            if await es_administrador(user_id):
                await show_admin_panel(query, context)
            else:
                await query.edit_message_text("❌ _No tienes permisos de administrador_", parse_mode='Markdown')
        
        elif data == "main_menu":
            welcome_text = f"""
*🎬 Bienvenido a {Config.PROJECT_NAME}*

¡Hola! Soy tu asistente para contenido exclusivo.
            """
            keyboard = [
                [InlineKeyboardButton("🤯 ¿CÓMO FUNCIONA? ⁉️", callback_data="how_it_works")],
                [InlineKeyboardButton("⭐️ Canales Principales 💫", callback_data="main_channels")],
                [
                    InlineKeyboardButton("💫 J.E Projects 💫", url="https://t.me/JEProjects"),
                    InlineKeyboardButton("➕ Más", callback_data="more_options")
                ],
            ]
            if await es_administrador(user_id):
                keyboard.append([InlineKeyboardButton("👨‍💼 Panel de Administrador", callback_data="admin_panel")])
            reply_markup = InlineKeyboardMarkup(keyboard)
            await query.edit_message_text(welcome_text, reply_markup=reply_markup, parse_mode='Markdown')
        
        elif data == "confirm_donation":
            user = query.from_user
            user_info = {
                'id': user.id,
                'username': user.username,
                'first_name': user.first_name
            }
            await show_donation_confirmation(query, context, user_info)
        
        # BOTONES DEL PANEL ADMIN
        elif data == "list_contents":
            if await es_administrador(user_id):
                await listar_command_callback(query, context)
        
        elif data == "detailed_stats":
            if await es_administrador(user_id):
                await detailed_stats_command(query, context)
        
        elif data == "user_stats":
            if await es_administrador(user_id):
                await user_stats_command(query, context)
        
        elif data == "donation_stats":
            if await es_administrador(user_id):
                await donation_stats_command(query, context)
        
        elif data == "manage_channels":
            if await es_administrador(user_id):
                await manage_channels_panel(query, context)
    
    except Exception as e:
        logging.error(f"Error en button_handler: {e}")
        try:
            await query.edit_message_text(
                "❌ _Ocurrió un error. Por favor, intenta nuevamente._",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("🏠 Menú Principal", callback_data="main_menu")]
                ])
            )
        except:
            pass

# =============================================
# 🏁 FUNCIÓN PRINCIPAL OPTIMIZADA PARA RENDER
# =============================================

async def automatic_maintenance_render(context: ContextTypes.DEFAULT_TYPE):
    """Mantenimiento automático optimizado para Render"""
    try:
        logging.info("🛠 Ejecutando mantenimiento automático (Render)")
        
        # Solo acciones esenciales
        with database_connection('contenidos.db') as conn:
            conn.execute("PRAGMA optimize")
        
        # Backup simulado
        RenderBackupManager().create_backup()
        
        # Limpiar cache si es muy grande
        if len(cache_manager._content_cache) > RenderConfig.CACHE_SIZE:
            cache_manager.invalidate_content_cache()
            logging.info("🧹 Cache limpiado por mantenimiento")
        
        logging.info("✅ Mantenimiento automático completado")
        
    except Exception as e:
        logging.error(f"❌ Error en mantenimiento automático: {e}")

def main_render():
    """Función principal optimizada para Render gratis"""
    try:
        # Configurar logging para Render
        logging.basicConfig(
            level=logging.INFO,
            format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
            handlers=[
                logging.StreamHandler()  # Solo stdout para Render
            ]
        )
        
        logging.info("🚀 Iniciando MediaCenter Bot en Render...")
        
        # Iniciar servidor web en hilo separado
        web_thread = threading.Thread(target=run_flask_server, daemon=True)
        web_thread.start()
        logging.info(f"🌐 Servidor web iniciado en puerto {RenderConfig.PORT}")
        
        # Inicialización ligera de bases de datos
        if not init_databases_render():
            logging.warning("Algunas bases de datos no se inicializaron correctamente")
        
        # Configurar aplicación de Telegram
        application = Application.builder().token(Config.BOT_TOKEN).build()
        
        # AGREGAR HANDLERS
        application.add_handler(CommandHandler("start", start_command))
        application.add_handler(CommandHandler("donar", donar_command))
        application.add_handler(CommandHandler("agregar", agregar_command))
        application.add_handler(CommandHandler("publicar", publicar_command))
        application.add_handler(CommandHandler("agregararchivo", agregar_archivo_command))
        application.add_handler(CommandHandler("listar", listar_command))
        application.add_handler(CommandHandler("info", info_command))
        application.add_handler(CommandHandler("permisos", permisos_command))
        application.add_handler(CommandHandler("resetdb", reset_db_command))
        application.add_handler(CommandHandler("estadisticas", stats_command))
        application.add_handler(CommandHandler("diagnostico", diagnostic_command))
        
        # NUEVOS COMANDOS AGREGADOS
        application.add_handler(CommandHandler("eliminar", eliminar_command))
        application.add_handler(CommandHandler("confi_canales", confi_canales_command))
        application.add_handler(CommandHandler("mantenimiento", maintenance_command))
        
        # Handler para mensajes de texto
        application.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_ad_message))
        
        # Handler para botones inline
        application.add_handler(CallbackQueryHandler(button_handler))
        
        # Configurar jobs con intervalos optimizados
        job_queue = application.job_queue
        if job_queue:
            # Menos frecuentes para ahorrar recursos
            job_queue.run_repeating(
                lambda context: asyncio.create_task(send_donation_reminder(context)),
                interval=timedelta(days=30),  # Mensual en lugar de 15 días
                first=60
            )
            
            # Mantenimiento cada 12 horas
            job_queue.run_repeating(
                lambda context: asyncio.create_task(automatic_maintenance_render(context)),
                interval=timedelta(hours=12),
                first=120
            )
        
        logging.info("✅ Bot completamente inicializado en Render")
        
        # Iniciar polling con timeouts optimizados
        application.run_polling(
            drop_pending_updates=True,
            allowed_updates=Update.ALL_TYPES,
            timeout=RenderConfig.POLLING_TIMEOUT
        )
        
    except Exception as e:
        logging.error(f"❌ Error crítico en main_render: {e}")
        # En Render, el sistema se reiniciará automáticamente

# =============================================
# 📋 FUNCIONES RESTANTES (optimizadas)
# =============================================

async def listar_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Listar todos los contenidos disponibles - Optimizado"""
    try:
        with database_connection('contenidos.db') as conn:
            c = conn.cursor()
            c.execute('''SELECT codigo, nombre, tipo, file_type_portada, file_type_contenido 
                         FROM contenidos WHERE file_id_portada IS NOT NULL LIMIT 50''')  # Límite para Render
            contenidos = c.fetchall()
        
        if not contenidos:
            await update.message.reply_text("*📭 No hay contenidos disponibles*", parse_mode='Markdown')
            return
        
        mensaje = "*📋 Contenidos Disponibles:*\n\n"
        for codigo, nombre, tipo, file_type_portada, file_type_contenido in contenidos:
            status = "✅" if file_type_contenido else "⚠️"
            mensaje += f"{status} *{codigo}* - _{nombre}_\n"
        
        await update.message.reply_text(mensaje, parse_mode='Markdown')
    except Exception as e:
        logging.error(f"Error en listar_command: {e}")
        await update.message.reply_text("❌ _Error al listar contenidos_", parse_mode='Markdown')

async def info_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Información detallada del contenido - Optimizado"""
    if not context.args:
        await update.message.reply_text("*ℹ️ Uso:* `/info CODIGO`", parse_mode='Markdown')
        return
    
    codigo = context.args[0].upper()
    
    try:
        with database_connection('contenidos.db') as conn:
            c = conn.cursor()
            c.execute('''SELECT codigo, nombre, tipo, file_type_portada, file_type_contenido 
                         FROM contenidos WHERE codigo=?''', (codigo,))
            contenido = c.fetchone()
        
        if not contenido:
            await update.message.reply_text("❌ _Código no encontrado_", parse_mode='Markdown')
            return
        
        codigo, nombre, tipo, file_type_portada, file_type_contenido = contenido
        
        mensaje = f"*📄 Información del Contenido:*\n\n"
        mensaje += f"*🔖 Código:* `{codigo}`\n"
        mensaje += f"*📝 Nombre:* _{nombre}_\n"
        mensaje += f"*🎬 Tipo:* `{tipo}`\n"
        mensaje += f"*🖼 Portada:* `{file_type_portada or '❌ No asignada'}`\n"
        mensaje += f"*📦 Contenido:* `{file_type_contenido or '❌ No asignado'}`\n"
        mensaje += f"*📊 Estado:* _{'✅ Completo' if file_type_contenido else '⚠️ Incompleto'}_"
        
        await update.message.reply_text(mensaje, parse_mode='Markdown')
    except Exception as e:
        logging.error(f"Error en info_command: {e}")
        await update.message.reply_text("❌ _Error al obtener información_", parse_mode='Markdown')

async def permisos_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Verificar permisos del bot - Optimizado"""
    permisos_ok, mensaje = await verificar_permisos_bot(context)
    if permisos_ok:
        await update.message.reply_text("✅ _El bot tiene los permisos necesarios_", parse_mode='Markdown')
    else:
        await update.message.reply_text(f"❌ {mensaje}")

async def manage_channels_panel(query, context):
    """Panel de gestión de canales de promoción - Optimizado"""
    canales = get_promotion_channels()
    
    canales_text = "*📢 GESTIÓN DE CANALES DE PROMOCIÓN*\n\n"
    
    if canales:
        canales_text += "*Canales actualmente configurados:*\n"
        for i, (channel_id, channel_name, channel_username, invite_link) in enumerate(canales, 1):
            nombre_display = channel_name or "Sin nombre"
            username_display = channel_username or "Sin username"
            
            canales_text += f"*{i}. 🆔 ID:* `{channel_id}`\n"
            canales_text += f"   *📢 Nombre:* {nombre_display}\n"
            canales_text += f"   *👤 Username:* {username_display}\n\n"
    else:
        canales_text += "*📭 No hay canales configurados*\n\n"
    
    canales_text += (
        "*Comandos para gestionar canales:*\n\n"
        "• `/confi_canales listar` - Ver canales actuales\n"
        "• `/confi_canales agregar ID_CANAL` - Agregar canal\n"
        "• `/confi_canales eliminar ID_CANAL` - Eliminar canal\n\n"
        "*🔄 El botón 'Canales Principales' se actualiza automáticamente.*"
    )
    
    keyboard = [
        [InlineKeyboardButton("🔄 Actualizar Lista", callback_data="manage_channels")],
        [InlineKeyboardButton("🔙 Volver al Panel", callback_data="admin_panel")],
        [InlineKeyboardButton("🏠 Menú", callback_data="main_menu")]
    ]
    
    reply_markup = InlineKeyboardMarkup(keyboard)
    await query.edit_message_text(canales_text, reply_markup=reply_markup, parse_mode='Markdown')

async def donation_stats_command(query, context):
    """Estadísticas de donaciones para admin - Optimizado"""
    try:
        donation_stats = await get_donation_statistics()
        
        stats_text = f"""
*📈 ESTADÍSTICAS DE DONACIONES - {Config.PROJECT_NAME}*

*Resumen General:*
• `Total de donaciones:` {donation_stats['total_donations']}
• `Donantes únicos:` {donation_stats['unique_donors']}

"""
        
        keyboard = [
            [
                InlineKeyboardButton("🔙 Volver al Panel", callback_data="admin_panel"),
                InlineKeyboardButton("🔄 Actualizar", callback_data="donation_stats")
            ],
            [
                InlineKeyboardButton("🏠 Menú", callback_data="main_menu")
            ]
        ]
        
        reply_markup = InlineKeyboardMarkup(keyboard)
        await query.edit_message_text(stats_text, reply_markup=reply_markup, parse_mode='Markdown')
        
    except Exception as e:
        logging.error(f"Error en donation_stats_command: {e}")
        error_text = f"""
*❌ Error al cargar estadísticas de donaciones*

_Detalle del error:_ `{str(e)}`
        """
        
        keyboard = [
            [InlineKeyboardButton("🔙 Volver al Panel", callback_data="admin_panel")],
            [InlineKeyboardButton("🔄 Reintentar", callback_data="donation_stats")]
        ]
        
        reply_markup = InlineKeyboardMarkup(keyboard)
        await query.edit_message_text(error_text, reply_markup=reply_markup, parse_mode='Markdown')

async def user_stats_command(query, context):
    """Estadísticas detalladas de usuarios - Optimizado"""
    user_stats = await get_user_statistics()
    
    stats_text = f"""
*📈 ESTADÍSTICAS DE USUARIOS - {Config.PROJECT_NAME}*

*Resumen General:*
• `Usuarios totales:` {user_stats['total_users']}
• `Usuarios activos (30 días):` {user_stats['active_users']}
• `Nuevos usuarios hoy:` {user_stats['new_users_today']}
• `Total de entregas:` {user_stats['total_deliveries']}
• `Entregas hoy:` {user_stats['deliveries_today']}
    """
    
    keyboard = [
        [
            InlineKeyboardButton("🔙 Volver al Panel", callback_data="admin_panel"),
            InlineKeyboardButton("🔄 Actualizar", callback_data="user_stats")
        ],
        [
            InlineKeyboardButton("🏠 Menú", callback_data="main_menu")
        ]
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)
    await query.edit_message_text(stats_text, reply_markup=reply_markup, parse_mode='Markdown')

async def detailed_stats_command(query, context):
    """Estadísticas detalladas para admin - Optimizado"""
    stats = await get_bot_statistics()
    
    completitud = (stats['completos']/stats['total']*100) if stats['total'] > 0 else 0
    
    stats_text = f"""
*📈 ESTADÍSTICAS DETALLADAS - {Config.PROJECT_NAME}*

*Resumen General:*
• `Total de contenidos:` {stats['total']}
• `Contenidos completos:` {stats['completos']}
• `Contenidos incompletos:` {stats['incompletos']}

*Porcentajes:*
• `Completitud:` {completitud:.1f}%

*Recomendaciones:*
{'✅ *Todo está al día*' if stats['incompletos'] == 0 else f'⚠️ *Hay {stats["incompletos"]} contenidos sin archivo asociado*'}
    """
    
    keyboard = [
        [
            InlineKeyboardButton("🔙 Volver al Panel", callback_data="admin_panel"),
            InlineKeyboardButton("🔄 Actualizar", callback_data="detailed_stats")
        ],
        [
            InlineKeyboardButton("🏠 Menú", callback_data="main_menu")
        ]
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)
    await query.edit_message_text(stats_text, reply_markup=reply_markup, parse_mode='Markdown')

async def listar_command_callback(query, context):
    """Versión callback del comando listar - Optimizado"""
    try:
        with database_connection('contenidos.db') as conn:
            c = conn.cursor()
            c.execute('''SELECT codigo, nombre, tipo, file_type_portada, file_type_contenido 
                         FROM contenidos WHERE file_id_portada IS NOT NULL LIMIT 30''')  # Límite reducido
            contenidos = c.fetchall()
        
        if not contenidos:
            await query.edit_message_text("*📭 No hay contenidos disponibles*", parse_mode='Markdown')
            return
        
        mensaje = "*📋 CONTENIDOS DISPONIBLES:*\n\n"
        for codigo, nombre, tipo, file_type_portada, file_type_contenido in contenidos:
            status = "✅" if file_type_contenido else "⚠️"
            mensaje += f"{status} *{codigo}* - _{nombre}_\n"
        
        keyboard = [[
            InlineKeyboardButton("🔙 Volver al Panel", callback_data="admin_panel"),
            InlineKeyboardButton("🏠 Menú", callback_data="main_menu")
        ]]
        reply_markup = InlineKeyboardMarkup(keyboard)
        await query.edit_message_text(mensaje, reply_markup=reply_markup, parse_mode='Markdown')
    except Exception as e:
        logging.error(f"Error en listar_command_callback: {e}")
        await query.edit_message_text("❌ _Error al listar contenidos_", parse_mode='Markdown')

async def handle_ad_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Manejar el mensaje de publicidad - Optimizado"""
    user_id = update.effective_user.id
    
    if not await es_administrador(user_id):
        return
    
    if not context.user_data.get('ad_flow'):
        return
    
    # Para Render, deshabilitamos el sistema de publicidad masiva
    # ya que puede consumir muchos recursos en el plan gratuito
    context.user_data['ad_flow'] = False
    
    await update.message.reply_text(
        "*❌ Sistema de publicidad deshabilitado*\n\n"
        "_En el plan gratuito de Render, el envío masivo de publicidad está deshabilitado "
        "para evitar el agotamiento de recursos._\n\n"
        "_Considera actualizar a un plan superior para habilitar esta función._",
        parse_mode='Markdown'
    )

# =============================================
# 🏁 INICIO DEL BOT OPTIMIZADO
# =============================================

if __name__ == '__main__':
    main_render()