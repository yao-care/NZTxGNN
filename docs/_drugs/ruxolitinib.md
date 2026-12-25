---
layout: default
title: Ruxolitinib
parent: Model Prediction Only (L5)
nav_order: 415
evidence_level: L5
indication_count: 10
last_modified_at: 2026-11-24
monitor_inn: "RUXOLITINIB"
predicted_indications: ["uterine corpus perivascular epithelioid cell tumor", "benign PEComa", "lymphangiomyoma", "lymphangioleiomyomatosis", "liposarcoma", "familial rhabdoid tumor", "lung PEComa", "ovarian myxoid liposarcoma", "hemophagocytic syndrome associated with an infection", "acquired hemophagocytic lymphohistiocytosis associated with malignant disease"]
description: "Ruxolitinib: predicted new indication Uterine corpus perivascular epithelioid cell tumor (evidence level L5). In New Zealand: 4 Pharmac Schedule items"
---

# Ruxolitinib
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

## Ruxolitinib: Uterine corpus perivascular epithelioid cell tumor
{: .text-alpha }

## One-Sentence Summary

Ruxolitinib is a JAK1/2 inhibitor originally used for myeloproliferative neoplasms such as polycythemia vera and myelofibrosis.
The TxGNN model's top-ranked prediction is **uterine corpus perivascular epithelioid cell tumor**, which has **no clinical trials and no publications** behind it, so it rests on model prediction alone.
The best-supported alternative direction is **hemophagocytic lymphohistiocytosis (HLH)**, with **20 publications** (no registered trials), mostly case series, retrospective cohorts and one prospective stratified study.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Uterine corpus perivascular epithelioid cell tumor |
| TxGNN Prediction Score | 0.9973 |
| Evidence Level | L5 (for the top-ranked prediction) |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (4 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 4 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for ruxolitinib: "Ruxolitinib, a kinase inhibitor, inhibits Janus Associated Kinases (JAKs), JAK1 and JAK2, which mediate the signaling of a number of cytokines and growth factors that are important for hematopoiesis and immune function. JAK signaling involves recruitment of STATs (signal transducers and activators of transcription) to cytokine receptors, activation, and subsequent localization of STATs to the nucleus leading to modulation of gene expression." ([DailyMed: Jakafi (ruxolitinib) prescribing information, Incyte Corporation](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=f1c82580-87ae-11e0-bc84-0002a5d5c51b), label version 2026-07-20; accessed 2026-11-19.) Based on general knowledge, ruxolitinib inhibits JAK1 and JAK2, which blocks JAK-STAT signalling. This is the pathway that drives myeloproliferative neoplasms and many cytokine-mediated inflammatory states.

For the top-ranked prediction (uterine PEComa), the link is speculative. PEComa is mainly associated with mTOR/TSC pathway activation, and any crosstalk with JAK-STAT is unsupported by the supplied data. The high TxGNN score comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence. The same applies to the other PEComa-family and lymphangioleiomyomatosis predictions (ranks 2–4, 7). In lymphangioleiomyomatosis the established therapy targets mTOR, and no JAK-inhibitor evidence was provided. Benign PEComa generally does not require systemic therapy, so its clinical rationale is weak.

Two other predictions have a more credible rationale:

- **Hemophagocytic lymphohistiocytosis (HLH; ranks 9–10):** HLH is a hyperinflammatory syndrome driven by interferon-gamma and cytokine signalling through JAK-STAT. Murine models show a mechanistic benefit with ruxolitinib, and clinical reports exist, mainly in infection-associated (EBV) HLH.
- **Liposarcoma (rank 5):** Preclinical work shows JAK-STAT signalling controls cancer stem cell properties and chemotherapy resistance in myxoid liposarcoma. This supports a research hypothesis only, with no clinical data.

## Clinical Trial Evidence

Currently no related clinical trials registered for any of the ten predicted indications.

## Literature Evidence

No literature was provided for the top-ranked prediction (uterine PEComa). The table below covers the best-supported prediction, HLH associated with infection (rank 9). It lists a selection of 10 of the 20 publications, prioritising clinical studies. Study types are inferred from titles and abstracts and should be verified against the full texts.

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [35344583](https://pubmed.ncbi.nlm.nih.gov/35344583/) | 2022 | Prospective stratified study | Blood | Ruxolitinib as first-line agent in paediatric HLH, with treatment stratified by early response |
| [40665481](https://pubmed.ncbi.nlm.nih.gov/40665481/) | 2025 | Retrospective cohort | Br J Haematol | Ruxolitinib-based regimen (n=53) compared with adjusted HLH-94 chemotherapy (n=42) in paediatric EBV-HLH |
| [33523540](https://pubmed.ncbi.nlm.nih.gov/33523540/) | 2021 | Case series | Eur J Haematol | Ruxolitinib as adjunctive therapy in secondary HLH |
| [31879790](https://pubmed.ncbi.nlm.nih.gov/31879790/) | 2020 | Retrospective cohort | Ann Hematol | Ruxolitinib for steroid-refractory acute GVHD in 12 patients with EBV-HLH undergoing allo-HSCT |
| [37787838](https://pubmed.ncbi.nlm.nih.gov/37787838/) | 2023 | Case analysis | Ann Hematol | Sintilimab plus ruxolitinib as compassionate therapy in 12 adults with EBV-HLH |
| [41934358](https://pubmed.ncbi.nlm.nih.gov/41934358/) | 2026 | Retrospective survey | Pediatr Hematol Oncol | Nationwide Japanese survey of ruxolitinib use in 17 children with HLH |
| [38691058](https://pubmed.ncbi.nlm.nih.gov/38691058/) | 2024 | Case report | J Pediatr Hematol Oncol | Emapalumab plus ruxolitinib and dexamethasone in EBV-HLH with multiorgan damage and severe infection |
| [36263041](https://pubmed.ncbi.nlm.nih.gov/36263041/) | 2022 | Case report | Front Immunol | Ruxolitinib as first-line therapy for secondary HLH in patients with AIDS |
| [31015190](https://pubmed.ncbi.nlm.nih.gov/31015190/) | 2019 | Preclinical (murine) | Blood | Mechanisms of ruxolitinib action in murine HLH models |
| [31943120](https://pubmed.ncbi.nlm.nih.gov/31943120/) | 2020 | Review | QJM | Review of adult HLH |

For liposarcoma (rank 5), only two preclinical studies on JAK-STAT signalling in myxoid liposarcoma are available (PMIDs [35186752](https://pubmed.ncbi.nlm.nih.gov/35186752/) and [30650179](https://pubmed.ncbi.nlm.nih.gov/30650179/)).

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2627817 | Jakavi | Ruxolitinib | Tab 10mg | Yes |
| 2554771 | Jakavi | Ruxolitinib | Tab 15 mg | Yes |
| 2554798 | Jakavi | Ruxolitinib | Tab 20 mg | Yes |
| 2554763 | Jakavi | Ruxolitinib | Tab 5 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-ruxolitinib-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Jakavi, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> • Jakavi is indicated for the treatment of disease-related splenomegaly or symptoms in patients with primary myelofibrosis, post-polycythemia vera myelofibrosis or post- essential thrombocythemia myelofibrosis.
> • Jakavi is indicated for the treatment of adult patients with polycythemia vera who are resistant to or intolerant of hydroxyurea.

Source: [Jakavi — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/j/jakavitab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2554763; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-ruxolitinib-1 -->

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Targeted therapy (JAK1/2 kinase inhibitor), not a conventional cytotoxic agent |
| Myelosuppression Risk | Please refer to the package insert warnings and precautions |
| Emetogenicity Classification | Please refer to the package insert warnings and precautions |
| Monitoring Items | Please refer to the package insert warnings and precautions (typically blood counts and liver and renal function) |
| Handling Protection | Please refer to the package insert warnings and precautions |

<!-- review:begin nz-pk-20261224-ruxolitinib-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for ruxolitinib. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "JAKAFI Ruxolitinib achieves C max within 1 hour to 2 hours post-dose. Oral absorption of ruxolitinib is estimated to be at least 95%." |
| Distribution | "The mean ruxolitinib volume of distribution at steady-state is 72 L (coefficient of variation [CV] 29%) in patients with MF and 75 L (23%) in patients with PV. Protein binding of ruxolitinib is approximately 97%, mostly to albumin." |
| Elimination | "JAKAFI The mean elimination half-life of ruxolitinib is approximately 3 hours and the mean elimination half-life of ruxolitinib and its metabolites is approximately 5.8 hours in healthy volunteers. Ruxolitinib clearance (%CV) was 17.7 L/h in women and 22.1 L/h in men with MF (39%)." |
| Metabolism | "Ruxolitinib is metabolized by CYP3A4 and to a lesser extent by CYP2C9." |
| Excretion | "Following a single oral dose of radiolabeled ruxolitinib, 74% of radioactivity was excreted in urine and 22% via feces. Unchanged drug accounted for less than 1% of the excreted total radioactivity." |

Source: [DailyMed: Jakafi (ruxolitinib) prescribing information, Incyte Corporation](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=f1c82580-87ae-11e0-bc84-0002a5d5c51b), label version 2026-07-20; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-ruxolitinib-1 -->

## Safety Considerations

- **Drug Interactions:** The interaction screen returned 100 interacting drugs. The sample reviewed includes the following:
  - **Major:** clarithromycin, cobicistat, deferasirox, deferiprone, ibritumomab tiuxetan, tositumomab, tositumomab (I-131), samarium (153Sm) lexidronam
  - **Moderate:** dexamethasone, rosuvastatin, dexfenfluramine, fenfluramine, sibutramine, troglitazone, palifermin, strontium chloride Sr-89

  Dexamethasone is a notable moderate interaction because it is part of standard HLH therapy.

Package insert warnings and contraindications could not be retrieved, so please refer to the package insert for them.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The top-ranked prediction (uterine PEComa) is supported only by a model score, with no trials or publications, and a mechanistic link that is speculative. HLH is the most credible repurposing direction (L3 evidence, mostly non-randomized), but it is a lower-ranked prediction and would need its own evaluation. Liposarcoma remains a preclinical research question.

<!-- review:begin nz-lic-20261106-ruxolitinib-1 -->

> **Review correction (2026-11-06)**: Originally stated: "The top-ranked prediction (uterine PEComa) is supported only by a model score, with no trials or publications, and a mechanistic link that is speculative. Ruxolitinib is currently marketed in New Zealand (4 of 4 licences valid)." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-ruxolitinib-1 -->

**To proceed, the following is needed:**
- Mechanism-of-action data for ruxolitinib to support the mechanistic-link analysis
- Package insert warnings and contraindications from Medsafe, which are required before any safety screening
- Clarification of the current New Zealand supply route
- For HLH: full-text verification of study designs, and ideally a prospective or randomised trial before any decision beyond a research question
- For uterine PEComa: preclinical or clinical evidence of JAK-STAT dependence, compared against mTOR-targeted therapy

<!-- review:begin nz-lic-20261106-ruxolitinib-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of why the licences were cancelled, and the current New Zealand supply route" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-ruxolitinib-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Ruxolitinib is currently marketed in New Zealand (4 of 4 licences valid)" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "why the licences were cancelled, and" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism-of-action data are not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Jakafi (ruxolitinib) prescribing information, Incyte Corporation](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=f1c82580-87ae-11e0-bc84-0002a5d5c51b) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Elimination, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Jakafi (ruxolitinib) prescribing information, Incyte Corporation](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=f1c82580-87ae-11e0-bc84-0002a5d5c51b) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Jakavi added as a quotation | Added a sourced section | [Jakavi — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/j/jakavitab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

