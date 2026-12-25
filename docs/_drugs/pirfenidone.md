---
layout: default
title: Pirfenidone
parent: Model Prediction Only (L5)
nav_order: 369
evidence_level: L5
indication_count: 10
last_modified_at: 2026-11-24
monitor_inn: "PIRFENIDONE"
predicted_indications: ["extracutaneous mastocytoma", "dermatofibrosarcoma protuberans", "aggressive systemic mastocytosis", "heart fibrosarcoma", "conventional fibrosarcoma", "autosomal recessive familial Mediterranean fever", "kidney fibrosarcoma", "hepatic infarction", "fibroblastic neoplasm", "low grade fibromyxoid sarcoma"]
description: "Pirfenidone: predicted new indication Extracutaneous mastocytoma (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Pirfenidone
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **10** 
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

## Pirfenidone: Extracutaneous mastocytoma
{: .text-alpha }

## One-Sentence Summary

Pirfenidone was originally used to treat idiopathic pulmonary fibrosis and related interstitial pneumonias.
The TxGNN model predicts it may be effective for **extracutaneous mastocytoma**, but this is a **model prediction only**, with **0 clinical trials** and **0 publications** supporting this specific indication.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Extracutaneous mastocytoma |
| TxGNN Prediction Score | 0.9971 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for pirfenidone: "The mechanism of action of pirfenidone in the treatment of IPF has not been established." ([DailyMed: Esbriet (pirfenidone) prescribing information, Genentech, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=2e8c3537-36d7-4de5-9b5c-7a624b9a9e6e), label version 2025-12-05; accessed 2026-11-19.) Based on known information, pirfenidone is an anti-fibrotic drug whose efficacy in idiopathic pulmonary fibrosis is established. It is reported to suppress TGF-β signaling, which is the main basis for its anti-fibrotic action.

For extracutaneous mastocytoma, the mechanistic link is weak. Mast cell neoplasia is driven mainly by KIT signaling, and pirfenidone is not known to target KIT. The high score (0.9971) comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence. No trials or publications support this prediction.

The other top-ranked predictions are also unsupported by clinical data. Those with at least a plausible mechanism include:
- **Dermatofibrosarcoma protuberans** (score 0.9941): this tumour is driven by the COL1A1-PDGFB fusion, and pirfenidone has reported effects on PDGF and TGF-β signaling. No direct evidence was provided, and standard therapy is surgery or imatinib.
- **Fibroblastic neoplasm** (score 0.9923): this is the only prediction with any literature. That literature is indirect and includes possible harm signals (see below).

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

No literature was found for extracutaneous mastocytoma. The only predicted indication with literature in the compiled data is **fibroblastic neoplasm** (rank 9), shown below for reference.

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [12907346](https://pubmed.ncbi.nlm.nih.gov/12907346/) | 2003 | Pilot clinical study | Am J Gastroenterol | Pilot project testing pirfenidone, a noncytotoxic oral anti-fibrotic, for desmoid tumours in familial adenomatous polyposis; results not available in the compiled data |
| [27835939](https://pubmed.ncbi.nlm.nih.gov/27835939/) | 2016 | In vitro study | BMC Musculoskelet Disord | Pirfenidone inhibits TGF-β1-driven activity in Dupuytren's disease-derived fibroblasts |
| [30927912](https://pubmed.ncbi.nlm.nih.gov/30927912/) | 2019 | In vitro study | BMC Musculoskelet Disord | Examines pirfenidone's effect on TGF-β1-stimulated non-SMAD signaling in Dupuytren's fibroblasts |
| [35129055](https://pubmed.ncbi.nlm.nih.gov/35129055/) | 2022 | Preclinical/Review | Pharm Dev Technol | Explores pirfenidone as a locally injected anti-fibrotic for Dupuytren's disease |
| [29702057](https://pubmed.ncbi.nlm.nih.gov/29702057/) | 2018 | Case report | Perm J | Undifferentiated pleomorphic sarcoma reported after pirfenidone use (possible safety signal) |
| [32572469](https://pubmed.ncbi.nlm.nih.gov/32572469/) | 2020 | Case report | Rheumatology (Oxford) | Multiple eruptive dermatofibromas aggravated by mycophenolate mofetil and pirfenidone in a patient with systemic sclerosis |

This evidence is preclinical and anecdotal. It does not support efficacy against fibroblastic neoplasms, and the two case reports raise possible harm signals.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2715961 | Pirfenidone Sandoz | Pirfenidone | Tab 267 mg | Yes |
| 2715988 | Pirfenidone Sandoz | Pirfenidone | Tab 801 mg | Yes |
| 2735652 | Pirfenidone Sandoz | Pirfenidone | Tab 801 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-pirfenidone-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for pirfenidone. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "After single oral-dose administration of 801 mg pirfenidone (three 267 mg capsules), the maximum observed plasma concentration (C max ) was achieved between 30 minutes and 4 hours (median time of 0.5 hours). Food decreased the rate and extent of absorption." |
| Distribution | "Pirfenidone binds to human plasma proteins, primarily to serum albumin, in a concentration- independent manner over the range of concentrations observed in clinical trials. The overall mean binding was 58% at concentrations observed in clinical studies (1 to 10 mcg/mL)." |
| Metabolism | "In vitro profiling studies in hepatocytes and liver microsomes have shown that pirfenidone is primarily metabolized in the liver by CYP1A2 and multiple other CYPs (CYP2C9, 2C19, 2D6, and 2E1). Oral administration of pirfenidone tablets results in the formation of four metabolites." |
| Elimination | "The mean terminal half-life is approximately 3 hours in healthy subjects. Pirfenidone is excreted predominantly as metabolite 5-carboxy-pirfenidone, mainly in the urine (approximately 80% of the dose)." |

Source: [DailyMed: pirfenidone prescribing information, Micro Labs Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1abc06c7-6a45-4a0b-b2da-c228aaa137ed), label version 2025-06-04; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-pirfenidone-1 -->

<!-- review:begin nz-lsmpc-20261225-pirfenidone-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Pirfenidone Sandoz, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Pirfenidone Sandoz is indicated for the treatment of idiopathic pulmonary fibrosis (IPF)

Source: [Pirfenidone Sandoz — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/p/PirfenidoneSandoztab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2715961; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-pirfenidone-1 -->

## Safety Considerations

- **Drug Interactions**: 100 interactions were identified in the interaction database. The 20 reviewed here are all rated Moderate. They include:
  - Acid suppressants: omeprazole, esomeprazole, lansoprazole, cimetidine
  - Other agents: bupropion, naltrexone, ticlopidine, disulfiram, deferasirox, eliglustat, ivacaftor, miconazole, obeticholic acid, rolapitant

  Many of these are likely to involve metabolic (CYP) pathways, but the compiled data do not give mechanisms.
- **Case-report signals**: Reports of undifferentiated pleomorphic sarcoma and aggravated dermatofibromas after pirfenidone use (see Literature Evidence) warrant caution if the drug were considered for fibroblast-derived tumours.

Package insert warnings and contraindications were not available in the compiled data. Please refer to the package insert for full safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests on a model score alone (L5), with no clinical trials or literature for extracutaneous mastocytoma and no plausible link to KIT-driven disease. Approved KIT-directed therapies exist.

**To proceed, the following is needed:**
- Package insert warnings and contraindications from Medsafe, which are needed before any safety screening
- Detailed mechanism of action data (for example from DrugBank)
- Preclinical evidence (for example mast cell or KIT-driven models) showing a biological effect in this disease
- Review of the sarcoma and dermatofibroma case reports as a safety signal
- Consideration of other predictions with a more plausible mechanism, such as dermatofibrosarcoma protuberans, though these also lack direct evidence

<!-- review:begin nz-lic-20261106-pirfenidone-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Review of the sarcoma and dermatofibroma case reports as a safety signal / Clarification of the New Zealand licence status, given that both licences are cancelled" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-pirfenidone-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Clarification of the New Zealand licence status, given that both licences are cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Esbriet (pirfenidone) prescribing information, Genentech, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=2e8c3537-36d7-4de5-9b5c-7a624b9a9e6e) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism, Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: pirfenidone prescribing information, Micro Labs Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1abc06c7-6a45-4a0b-b2da-c228aaa137ed) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Pirfenidone Sandoz added as a quotation | Added a sourced section | [Pirfenidone Sandoz — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/p/PirfenidoneSandoztab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

