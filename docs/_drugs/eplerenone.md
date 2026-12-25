---
layout: default
title: Eplerenone
parent: Model Prediction Only (L5)
nav_order: 182
evidence_level: L5
indication_count: 4
last_modified_at: 2026-11-24
monitor_inn: "EPLERENONE"
predicted_indications: ["pulmonary hypertension owing to lung disease and/or hypoxia", "pulmonary hypertension with unclear multifactorial mechanism", "malignant hypertensive renal disease", "Braddock syndrome"]
description: "Eplerenone: predicted new indication Pulmonary hypertension owing to lung disease and/or hypoxia (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Eplerenone
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **4** 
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

## Eplerenone: Pulmonary hypertension owing to lung disease and/or hypoxia
{: .text-alpha }

## One-Sentence Summary

Eplerenone is a mineralocorticoid receptor antagonist originally used to treat hypertension.
The TxGNN model predicts it may be effective for **pulmonary hypertension owing to lung disease and/or hypoxia**,
but there are **no registered clinical trials** and the **13 publications** retrieved are mostly preclinical, indirect, or review-level, so this remains a research question.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Pulmonary hypertension owing to lung disease and/or hypoxia |
| TxGNN Prediction Score | 0.9950 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for eplerenone: "Eplerenone binds to the mineralocorticoid receptor and blocks the binding of aldosterone, a component of the renin-angiotensin-aldosterone-system (RAAS). Aldosterone synthesis, which occurs primarily in the adrenal gland, is modulated by multiple factors, including angiotensin II and non-RAAS mediators such as adrenocorticotropic hormone (ACTH) and potassium." ([DailyMed: Inspra (eplerenone) prescribing information, Viatris Specialty LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1a52bedc-8e2c-4116-a296-a87770676b4a), label version 2025-06-23; accessed 2026-11-19.) Based on known information, eplerenone is a selective mineralocorticoid receptor (MR) antagonist. Its efficacy in hypertension is established, and mechanistically it may be applicable to pulmonary hypertension driven by hypoxia.

The literature points to a plausible link. Hypoxia can activate MR signalling and aldosterone synthesis. In preclinical work, hypoxia-driven aldosterone production in pulmonary artery endothelial cells promoted pulmonary vascular fibrosis, and aldosterone signalling promoted abnormal pulmonary artery smooth muscle cell survival. In animal models, eplerenone also reduced hypoxia-related atrial remodelling, and MR antagonists improved established pulmonary arterial hypertension in a rat model.

These findings are indirect. The human data come from obstructive sleep apnoea with systemic hypertension, not from pulmonary arterial pressure or pulmonary vascular remodelling. The very high TxGNN score is a computational prediction and not clinical evidence.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [27230560](https://pubmed.ncbi.nlm.nih.gov/27230560/) | 2016 | Clinical study (small) | Pol Arch Med Wewn | Eplerenone tested on obstructive sleep apnoea severity and arterial stiffness in resistant hypertension; indirect to pulmonary hypertension |
| [41483355](https://pubmed.ncbi.nlm.nih.gov/41483355/) | 2026 | Review | Curr Hypertens Rep | Reviews aldosterone blockade for blood pressure and oxygenation in sleep apnoea-related hypertension |
| [35043674](https://pubmed.ncbi.nlm.nih.gov/35043674/) | 2022 | Preclinical (rat) | Am J Physiol Lung Cell Mol Physiol | Eplerenone and spironolactone tested in established pulmonary arterial hypertension in the SU5416-hypoxia rat model, focusing on interventricular dependence |
| [29499691](https://pubmed.ncbi.nlm.nih.gov/29499691/) | 2018 | Preclinical | BMC Pulm Med | Eplerenone attenuated pulmonary vascular remodelling more than right ventricular remodelling in pulmonary arterial hypertension |
| [25001622](https://pubmed.ncbi.nlm.nih.gov/25001622/) | 2014 | Preclinical | Circulation | Hypoxia upregulates StAR and stimulates aldosterone synthesis in pulmonary artery endothelial cells, promoting vascular fibrosis |
| [27006450](https://pubmed.ncbi.nlm.nih.gov/27006450/) | 2016 | Preclinical | FASEB J | Aldosterone upregulates Raptor (mTORC1) and promotes abnormal pulmonary artery smooth muscle cell survival |
| [35568141](https://pubmed.ncbi.nlm.nih.gov/35568141/) | 2022 | Preclinical (rat) | Cardiovasc Pathol | Eplerenone improved atrial remodelling induced by chronic intermittent hypoxia |
| [35346763](https://pubmed.ncbi.nlm.nih.gov/35346763/) | 2022 | Preclinical (rat) | Exp Gerontol | Chronic intermittent hypoxia induced renal fibrosis via MR activation |
| [15199296](https://pubmed.ncbi.nlm.nih.gov/15199296/) | 2004 | Review | Curr Opin Nephrol Hypertens | Glucocorticoids can activate the mineralocorticoid receptor and contribute to hypertension |
| [39707386](https://pubmed.ncbi.nlm.nih.gov/39707386/) | 2024 | Preclinical | Cell Commun Signal | Eplerenone reduced cirrhosis-associated changes in hepatocyte glucose and lipid metabolism; hypoxia can activate hepatocyte MR |

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2619512 | Inspra | Eplerenone | Tab 25 mg | Yes |
| 2619520 | Inspra | Eplerenone | Tab 50 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-pk-20261224-eplerenone-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for eplerenone. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption and Distribution | "Mean peak plasma concentrations of eplerenone are reached approximately 1.5 to 2 hours following oral administration. Absorption is not affected by food." |
| Metabolism and Excretion | "Eplerenone metabolism is primarily mediated via CYP3A. No active metabolites of eplerenone have been identified in human plasma." |

Source: [DailyMed: eplerenone prescribing information, AvKARE](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=d953457e-0aff-6c38-e053-2995a90a7d32), label version 2026-01-14; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-eplerenone-1 -->

<!-- review:begin nz-lsmpc-20261225-eplerenone-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Inspra, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Inspra is indicated to reduce the risk of cardiovascular death in combination with standard therapy in patients who have evidence of heart failure and left ventricular impairment within 3 to 14 days of an acute myocardial infarction.

Source: [Inspra — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/i/inspratab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2619512; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-eplerenone-1 -->

## Safety Considerations

- **Disease-level contraindication signals (knowledge graph, not label text)**: liver disease, gallbladder disease, diabetic nephropathy, impaired renal function disease.
- **Drug Interactions**: 100 interactions were identified in total. Major-level examples include:
  - Aprepitant
  - Clarithromycin
  - Clotrimazole
  - Potassium chloride, potassium citrate and potassium bicarbonate (risk of hyperkalaemia)

  Moderate-level examples include corticosteroids (hydrocortisone, dexamethasone, prednisone, and others), SGLT2 inhibitors (canagliflozin, dapagliflozin, empagliflozin), acetylsalicylic acid, bupropion, miconazole, and the cannabinoids dronabinol and nabilone.

Package insert warnings and contraindications were not available for this report; please refer to the package insert.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests on a very high TxGNN score and on preclinical or indirect evidence. No clinical trials target pulmonary hypertension, and no human data address pulmonary pressures.

**To proceed, the following is needed:**
- Direct clinical evidence in pulmonary hypertension, such as a pilot or Phase 2 study with haemodynamic endpoints
- Detailed mechanism of action data
- Medsafe package insert warnings and contraindications, which are required for safety screening
- A regulatory pathway, including consideration of a new application or access route
- A safety plan for hyperkalaemia and renal impairment, given the interaction and contraindication signals

<!-- review:begin nz-lic-20261106-eplerenone-1 -->

> **Review correction (2026-11-06)**: Originally stated: "A regulatory pathway given the cancelled licences, including consideration of a new application or access route" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-eplerenone-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "given the cancelled licences" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Inspra (eplerenone) prescribing information, Viatris Specialty LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1a52bedc-8e2c-4116-a296-a87770676b4a) |
| 2026-12-24 | Pharmacokinetics section added (Absorption and Distribution, Metabolism and Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: eplerenone prescribing information, AvKARE](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=d953457e-0aff-6c38-e053-2995a90a7d32) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Inspra added as a quotation | Added a sourced section | [Inspra — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/i/inspratab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

