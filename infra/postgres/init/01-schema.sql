-- =============================================================================
-- Sistema Distribuído de Leilões Online em Tempo Real
-- Schema inicial do PostgreSQL (Seção 2.6 de overleaf/artigo.tex e AGENTS.md)
-- =============================================================================

-- 1. Usuários identificados por apelido (RF1)
CREATE TABLE IF NOT EXISTS usuarios (
    id SERIAL PRIMARY KEY,
    apelido VARCHAR(100) NOT NULL UNIQUE,
    criado_em TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Leilões e estado durável (RF2, RF3, RF6)
CREATE TABLE IF NOT EXISTS leiloes (
    id SERIAL PRIMARY KEY,
    descricao TEXT NOT NULL,
    preco_inicial NUMERIC(12, 2) NOT NULL CHECK (preco_inicial >= 0),
    incremento_minimo NUMERIC(12, 2) NOT NULL CHECK (incremento_minimo > 0),
    inicio TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    fim_original TIMESTAMPTZ NOT NULL,
    fim TIMESTAMPTZ NOT NULL,
    maior_lance NUMERIC(12, 2) DEFAULT NULL,
    vencedor_id INTEGER REFERENCES usuarios(id) ON DELETE SET NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'aberto'
        CHECK (status IN ('agendado', 'aberto', 'encerrado')),
    CONSTRAINT chk_leiloes_fim_original CHECK (fim_original >= inicio)
);

-- 3. Lances aceitos com sequência monotônica por leilão (RF4, Invariantes i-v)
-- Nota: o índice em (leilao_id, sequencia) não é UNIQUE propositalmente para
-- permitir que o teste da estratégia ingênua (naive) persista e evidencie
-- condições de corrida que o verificador de invariantes detectará.
CREATE TABLE IF NOT EXISTS lances (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    leilao_id INTEGER NOT NULL REFERENCES leiloes(id) ON DELETE CASCADE,
    usuario_id INTEGER NOT NULL REFERENCES usuarios(id) ON DELETE RESTRICT,
    valor NUMERIC(12, 2) NOT NULL CHECK (valor > 0),
    sequencia INTEGER NOT NULL CHECK (sequencia >= 1),
    aceito_em TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Índice composto exigido pelo artigo para reconstrução rápida do histórico
CREATE INDEX IF NOT EXISTS idx_lances_leilao_sequencia
    ON lances (leilao_id, sequencia);
