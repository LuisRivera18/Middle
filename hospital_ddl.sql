-- =============================================================================
-- SCRIPT MAESTRO DE REINICIO DEL SISTEMA HOSPITALARIO DISTRIBUIDO
-- =============================================================================
-- Instrucciones: Ejecutar este script en CADA UNO de los 4 nodos.
-- Comando: psql -h localhost -d hospital_db -U hospital_admin -f reset_hospital.sql
-- =============================================================================

-- 1. LIMPIEZA TOTAL (DROP)
-- Eliminamos las tablas en orden inverso a sus dependencias o usando CASCADE
DROP TABLE IF EXISTS VISITAS_DE_EMERGENCIA CASCADE;
DROP TABLE IF EXISTS CAMAS_DE_ATENCION CASCADE;
DROP TABLE IF EXISTS TRABAJADORES_SOCIALES CASCADE;
DROP TABLE IF EXISTS DOCTORES CASCADE;
DROP TABLE IF EXISTS PACIENTES CASCADE;
DROP TABLE IF EXISTS SALAS_DE_EMERGENCIA CASCADE;

-- =============================================================================
-- 2. CREACIÓN DE ESTRUCTURA (DDL)
-- =============================================================================

-- Tabla 1: Salas de Emergencia (Corresponden a los Nodos)
CREATE TABLE SALAS_DE_EMERGENCIA (
    sala_id INT PRIMARY KEY,
    nombre_sala VARCHAR(100) NOT NULL
);

-- Tabla 2: Camas de Atención
CREATE TABLE CAMAS_DE_ATENCION (
    cama_id INT PRIMARY KEY,
    numero_cama INT NOT NULL,
    sala_id INT NOT NULL,
    estado VARCHAR(20) NOT NULL DEFAULT 'libre', -- 'libre' u 'ocupada'
    FOREIGN KEY (sala_id) REFERENCES SALAS_DE_EMERGENCIA(sala_id)
);

-- Tabla 3: Doctores
CREATE TABLE DOCTORES (
    doctor_id SERIAL PRIMARY KEY,
    nombre_doctor VARCHAR(255) NOT NULL,
    estado VARCHAR(20) NOT NULL DEFAULT 'libre' -- 'libre' u 'ocupado'
);

-- Tabla 4: Trabajadores Sociales
CREATE TABLE TRABAJADORES_SOCIALES (
    trabajador_id SERIAL PRIMARY KEY,
    nombre_trabajador VARCHAR(255) NOT NULL,
    sala_id_labora INT NOT NULL,
    FOREIGN KEY (sala_id_labora) REFERENCES SALAS_DE_EMERGENCIA(sala_id)
);

-- Tabla 5: Pacientes
CREATE TABLE PACIENTES (
    paciente_id SERIAL PRIMARY KEY,
    nombre_paciente VARCHAR(255) NOT NULL
);

-- Tabla 6: Visitas de Emergencia
CREATE TABLE VISITAS_DE_EMERGENCIA (
    visita_id SERIAL PRIMARY KEY,
    folio_visita VARCHAR(255) UNIQUE,
    paciente_id INT NOT NULL,
    trabajador_id INT NOT NULL,
    doctor_id INT NOT NULL,
    sala_id INT NOT NULL,
    cama_id INT NOT NULL,
    motivo_ingreso TEXT,
    fecha_ingreso TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    fecha_alta TIMESTAMP,
    FOREIGN KEY (paciente_id) REFERENCES PACIENTES(paciente_id),
    FOREIGN KEY (trabajador_id) REFERENCES TRABAJADORES_SOCIALES(trabajador_id),
    FOREIGN KEY (doctor_id) REFERENCES DOCTORES(doctor_id),
    FOREIGN KEY (sala_id) REFERENCES SALAS_DE_EMERGENCIA(sala_id),
    FOREIGN KEY (cama_id) REFERENCES CAMAS_DE_ATENCION(cama_id)
);

-- =============================================================================
-- 3. POBLADO DE DATOS INICIALES (DML)
-- =============================================================================

-- A) Insertar las 4 Salas (Nodos 0, 1, 2, 3)
INSERT INTO SALAS_DE_EMERGENCIA (sala_id, nombre_sala) VALUES
(0, 'Norte (N0)'),
(1, 'Sur (N1)'),
(2, 'Este (N2)'),
(3, 'Oeste (N3)');

-- B) Insertar 4 Trabajadores Sociales (Uno por sala)
INSERT INTO TRABAJADORES_SOCIALES (nombre_trabajador, sala_id_labora) VALUES
('T.S. Laura Martínez', 0),
('T.S. Carlos Ruiz', 1),
('T.S. Ana Hernández', 2),
('T.S. Miguel Ángel Torres', 3);

-- C) Insertar 10 Doctores (Todos inician 'libre')
INSERT INTO DOCTORES (nombre_doctor, estado) VALUES
('Dr. Gregory House', 'libre'),
('Dr. Stephen Strange', 'libre'),
('Dra. Meredith Grey', 'libre'),
('Dr. Shaun Murphy', 'libre'),
('Dr. Emmett Brown', 'libre'),
('Dr. Hannibal Lecter', 'libre'),
('Dra. Dana Scully', 'libre'),
('Dr. John Dolittle', 'libre'),
('Dr. Julius Hibbert', 'libre'),
('Dr. Nick Riviera', 'libre');

-- D) Insertar Camas (4 por sala = 16 camas totales)
-- Nota: Usamos IDs espaciados (100, 200...) para identificarlas fácil visualmente
INSERT INTO CAMAS_DE_ATENCION (cama_id, numero_cama, sala_id, estado) VALUES
-- Sala 0
(101, 1, 0, 'libre'), (102, 2, 0, 'libre'), (103, 3, 0, 'libre'), (104, 4, 0, 'libre'),
-- Sala 1
(201, 1, 1, 'libre'), (202, 2, 1, 'libre'), (203, 3, 1, 'libre'), (204, 4, 1, 'libre'),
-- Sala 2
(301, 1, 2, 'libre'), (302, 2, 2, 'libre'), (303, 3, 2, 'libre'), (304, 4, 2, 'libre'),
-- Sala 3
(401, 1, 3, 'libre'), (402, 2, 3, 'libre'), (403, 3, 3, 'libre'), (404, 4, 3, 'libre');

-- Fin del script