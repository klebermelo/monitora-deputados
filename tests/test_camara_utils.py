"""Testes unitarios para utilitarios puros, validacoes anti-injection e formatacao PT-BR."""

from __future__ import annotations

import unittest
from datetime import date

from src.camara_utils import (
    calcular_hash_canonico,
    escapar_html_seguro,
    extrair_proxima_url,
    formatar_data_br,
    formatar_inteiro_br,
    formatar_mes_ano_br,
    formatar_moeda_br,
    formatar_pct_br,
    montar_caminhos_entidade,
    normalizar_digitos,
    obter_intervalo_mes,
    serializar_json_seguro_html,
    validar_catalogo,
    validar_entidade,
    validar_integridade_extracao,
    validar_periodo,
)


class TestCamaraUtils(unittest.TestCase):
    def test_validar_entidade_allowlist(self) -> None:
        self.assertEqual(validar_entidade("Deputados"), "deputados")
        with self.assertRaises(ValueError):
            validar_entidade("../etc/passwd")
        with self.assertRaises(ValueError):
            validar_entidade("despesas; DROP TABLE x")

    def test_validar_catalogo_regex(self) -> None:
        self.assertEqual(validar_catalogo("monitora_deputados"), "monitora_deputados")
        with self.assertRaises(ValueError):
            validar_catalogo("cat; DROP SCHEMA bronze")

    def test_validar_periodo_e_bissexto(self) -> None:
        self.assertEqual(validar_periodo("2025", "01", "03"), (2025, 1, 3))
        self.assertEqual(obter_intervalo_mes(2024, 2), ("2024-02-01", "2024-02-29"))
        self.assertEqual(obter_intervalo_mes(2025, 2), ("2025-02-01", "2025-02-28"))
        with self.assertRaises(ValueError):
            validar_periodo(2025, 5, 2)

    def test_montar_caminhos_entidade(self) -> None:
        caminhos = montar_caminhos_entidade("monitora_deputados", "despesas")
        self.assertEqual(
            caminhos["landing"], "/Volumes/monitora_deputados/bronze/landing/camara/despesas"
        )
        self.assertEqual(caminhos["tabela_bronze"], "monitora_deputados.bronze.despesas_raw")
        self.assertEqual(caminhos["tabela_silver"], "monitora_deputados.silver.fato_despesas")

    def test_trava_anti_carga_parcial(self) -> None:
        self.assertEqual(validar_integridade_extracao([{"id": 1}, {"id": 2}], 2), 2)
        with self.assertRaises(ValueError):
            validar_integridade_extracao([{"id": 1}], 5, contexto="despesas")

    def test_hash_canonico_deterministico(self) -> None:
        h1 = calcular_hash_canonico([{"b": 2, "a": 1}])
        h2 = calcular_hash_canonico([{"a": 1, "b": 2}])
        self.assertEqual(h1, h2)
        self.assertEqual(len(h1), 12)

    def test_extrair_proxima_url_apenas_https(self) -> None:
        links = [
            {"rel": "next", "href": "https://dadosabertos.camara.leg.br/api/v2/deputados?pagina=2"}
        ]
        self.assertTrue(extrair_proxima_url(links).startswith("https://"))
        self.assertIsNone(extrair_proxima_url([{"rel": "next", "href": "http://inseguro.local"}]))

    def test_formatadores_br_e_anti_xss(self) -> None:
        self.assertEqual(formatar_data_br(date(2025, 3, 9)), "09/03/2025")
        self.assertEqual(formatar_mes_ano_br(2025, 1), "Jan/2025")
        self.assertEqual(formatar_inteiro_br(42850), "42.850")
        self.assertEqual(formatar_moeda_br(1234567.89), "R$ 1.234.567,89")
        self.assertEqual(formatar_moeda_br(-50.5), "-R$ 50,50")
        self.assertEqual(formatar_pct_br(78.4), "78,4%")
        self.assertEqual(normalizar_digitos("02.012.862/0001-60"), "02012862000160")
        self.assertNotIn("<script>", escapar_html_seguro("<script>alert(1)</script>"))
        self.assertNotIn("</script>", serializar_json_seguro_html({"x": "</script>"}))


if __name__ == "__main__":
    unittest.main()
