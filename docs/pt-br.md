# Resumo em português

**Eventline** é um projeto de portfólio de engenharia de dados com um cenário
100% sintético de pedidos do e-commerce brasileiro.

**Problema:** uma origem CDC pode reenviar arquivos e eventos, entregar versões
atrasadas e gerar registros fora do contrato. Sem tratamento, relatórios
podem duplicar valores, perder correções ou sobrescrever uma versão mais nova.

**Ação:** pipeline Bronze/Silver/Gold com manifesto SHA-256, histórico de
versões, deduplicação exata e semântica, validação e quarentena, atualização
incremental dos grupos afetados e reconciliação independente do modelo
dimensional. O dashboard HTML acompanha resultados de negócio e saúde dos
lotes.

**Impacto observado no laboratório, seed 42:** 17.926 registros brutos,
17.038 versões aceitas, 691 duplicidades identificadas, 197 registros
isolados, 6.000 linhas de pedidos atuais. Os quatro lotes reexecutados foram
ignorados por identidade de conteúdo e as reconciliações passaram. São métricas
de simulação, não resultados de uma empresa real.

Execute os comandos do README. Nenhuma conta, API paga ou conexão de dados
corporativos é necessária. A implementação local usa Python + SQLite. O
exportador opcional Parquet foi testado, e o guia do Databricks mostra como
portar os conceitos; Spark/Delta não foi executado nem se afirma experiência
real de implantação com essa demonstração.

Projeto de portfólio de engenharia de dados; revise o código, reproduza os
testes e explique as decisões antes de apresentá-lo em entrevista.
