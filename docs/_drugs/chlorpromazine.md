---
layout: default
title: Chlorpromazine
parent: Model Prediction Only (L5)
nav_order: 96
drugbank_id: DB00477
evidence_level: L5
indication_count: 9
monitor_inn: "Chlorpromazine"
predicted_indications: ["retinal dystrophy with or without extraocular anomalies", "congenital disorder of glycosylation with defective fucosylation", "myopia X-linked", "syndromic myopia", "hydranencephaly (disease)", "polymicrogyria, perisylvian, with cerebellar hypoplasia and arthrogryposis", "myopia 26, X-linked, female-limited", "Charcot-Marie-Tooth disease, demyelinating, type 1G", "atypical glycine encephalopathy"]
last_modified_at: 2026-11-19
description: "Chlorpromazine: predicted new indication Retinal dystrophy with or without extraocular anomalies (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Chlorpromazine
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **9** 
{: .fs-6 .fw-300 }

---

## Table of Contents
{: .no_toc .text-delta }

1. TOC
{:toc}

---

<div id="pharmacist" markdown="1">

## Pharmacist Assessment Report

</div>

## Chlorpromazine: Phenothiazine antipsychotic (dopamine D2 receptor antagonist) → Retinal dystrophy with or without extraocular anomalies
{: .text-alpha }

## One-Sentence Summary

Chlorpromazine is a phenothiazine antipsychotic that acts on dopamine, serotonin, histamine and adrenergic receptors.
The TxGNN model predicts it may be effective for **retinal dystrophy with or without extraocular anomalies**, but **no clinical trials** and only **1 publication** were found, and that publication reports drug toxicity rather than benefit.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Retinal dystrophy with or without extraocular anomalies |
| TxGNN Prediction Score | 0.9995 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Clinical Pharmacology section of the US FDA-approved prescribing information for chlorpromazine: "The precise mechanism whereby the therapeutic effects of chlorpromazine are produced is not known. The principal pharmacological actions are psychotropic. It also exerts sedative and antiemetic activity. Chlorpromazine has actions at all levels of the central nervous system –primarily at subcortical levels – as well as on multiple organ systems." ([DailyMed: chlorpromazine prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=bd02d051-2a34-4cd3-a137-b965c0381267), label version 2026-11-10; accessed 2026-11-19.) Pharmacology data show that chlorpromazine binds many receptors: serotonin (5-HT1A, 2A, 2C, 6, 7), alpha-2 adrenergic, dopamine D1 to D5, and histamine H1.

A mechanistic link to retinal dystrophy is not established. The only related publication is a 1967 report of phototoxic reactions from high-dose chlorpromazine and thioridazine. It describes drug-induced harm, not therapeutic effect. Phenothiazines are known to accumulate in melanin-containing tissues such as the retina and uvea, which points to a potential safety concern rather than a treatment rationale. The high model score is therefore not supported by clinical evidence, and the available literature signal points toward harm.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [5336672](https://pubmed.ncbi.nlm.nih.gov/5336672/) | 1967 | Case report / toxicity observation | JAMA | Phototoxic reactions induced by high doses of chlorpromazine and thioridazine; documents toxicity, not benefit (no abstract available) |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 202525 | Largactil | Chlorpromazine hydrochloride | Inj 25 mg per ml, 2 ml | Yes |
| 202592 | Largactil | Chlorpromazine hydrochloride | Tab 100 mg | Yes |
| 202576 | Largactil | Chlorpromazine hydrochloride | Tab 25 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

- **Contraindications:** No label-based contraindication text is available. Please refer to the package insert for safety information.
- **Drug Interactions:** The interaction data compiled for this report list receptor-level pharmacology (dopamine, serotonin, histamine and alpha-2 adrenergic receptors, among others) rather than specific drug-drug interactions. Concurrent use with other drugs acting on these systems warrants review against the package insert.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests on a model score alone. No clinical trials exist, and the single publication reports phototoxicity, which suggests a possible safety liability in ocular tissue instead of a therapeutic benefit.

**To proceed, the following is needed:**
- Any preclinical or clinical study that directly examines chlorpromazine in retinal dystrophy
- Detailed mechanism-of-action data and a plausible mechanistic link to retinal disease
- A review of ocular safety (melanin binding, phototoxicity, retinal effects) from the package insert and the literature
- Confirmation of the current New Zealand licence status and approved indications from the package insert

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Detailed mechanism-of-action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: chlorpromazine prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=bd02d051-2a34-4cd3-a137-b965c0381267) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

