---
layout: default
title: Captopril
parent: Model Prediction Only (L5)
nav_order: 83
evidence_level: L5
indication_count: 3
monitor_inn: "CAPTOPRIL"
predicted_indications: ["malignant hypertensive renal disease", "pulmonary hypertension with unclear multifactorial mechanism", "pulmonary hypertension owing to lung disease and/or hypoxia"]
last_modified_at: 2026-11-19
description: "Captopril: predicted new indication malignant hypertensive renal disease (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Captopril
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **3** 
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

## Captopril: ACE inhibitor → malignant hypertensive renal disease
{: .text-alpha }

## One-Sentence Summary

Captopril is an angiotensin-converting enzyme (ACE) inhibitor that is listed in the New Zealand regulatory data.
The TxGNN model predicts it may be relevant to **malignant hypertensive renal disease** (score 0.9928).
No clinical trials are registered for this disease, and the one retrieved publication is a diagnostic case report, so current evidence for this direction is **model prediction only**.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | malignant hypertensive renal disease |
| TxGNN Prediction Score | 0.9928 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for captopril: "The mechanism of action of captopril tablets have not yet been fully elucidated. Its beneficial effects in hypertension and heart failure appear to result primarily from suppression of the renin-angiotensin-aldosterone system." ([DailyMed: captopril prescribing information, Bryant Ranch Prepack](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ccbffd30-4b21-4522-bdb8-abba8d592017), label version 2026-11-11; accessed 2026-11-19.) Captopril belongs to the ACE inhibitor class, which blocks the formation of angiotensin II, a key driver of vasoconstriction and blood-pressure regulation in the renin-angiotensin system (RAS).

Activation of the RAS is thought to contribute to the vascular and kidney damage seen in malignant hypertensive nephrosclerosis. Blocking this pathway is therefore mechanistically plausible. This is a theoretical rationale only. The high TxGNN score is not backed by clinical data, and no study retrieved for this report tests captopril as a treatment for this disease.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [28902735](https://pubmed.ncbi.nlm.nih.gov/28902735/) | 2017 | Case report | Clin Nucl Med | A positive captopril renography (a diagnostic test) in a patient with renin-dependent hypertension. CT showed intact renal arteries but a large chromophobe renal cell carcinoma, and hypertension resolved after nephrectomy. This is diagnostic use only and gives no therapeutic evidence. |

This publication does not directly study malignant hypertensive renal disease, so it does not raise the evidence level above L5.

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2657775 | DP-Captopril | Captopril | Oral liq 5 mg per ml | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-pk-20261224-captopril-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for captopril. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "After oral administration of therapeutic doses of captopril tablets, rapid absorption occurs with peak blood levels at about one hour. The presence of food in the gastrointestinal tract reduces absorption by about 30 to 40 percent; captopril therefore should be given one hour before meals. Based on carbon-14 labeling, average minimal absorption is approximately 75 percent. In a 24-hour period, over 95 percent of the absorbed dose is eliminated in the urine; 40 to 50 percent is unchanged drug; most of the remainder is the disulfide dimer of captopril tablets and captopril-cysteine disulfide." |

Source: [DailyMed: captopril prescribing information, American Health Packaging](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=9b54feb0-13cd-46a8-9924-f12880381196), label version 2024-12-02; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-captopril-1 -->

<!-- review:begin nz-lsmpc-20261225-captopril-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for DP-Captopril, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Hypertension
> DP-Captopril is indicated for the treatment of hypertension.

Source: [DP-Captopril — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/d/dpCaptoprilsol.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2657775; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-captopril-1 -->

## Safety Considerations

- **Drug Interactions**: The interaction database lists 100 interacting drugs for captopril. The main examples are below.
  - Moderate interactions: corticosteroids (hydrocortisone, dexamethasone, betamethasone, budesonide, triamcinolone), antidiabetic agents (metformin, alogliptin, chlorpropamide, acetohexamide, exenatide, and the SGLT2 inhibitors canagliflozin, dapagliflozin, empagliflozin and ertugliflozin), morphine, acetylsalicylic acid, bupropion and dronabinol.
  - Minor interactions: the antacids aluminium hydroxide and calcium carbonate.

Package insert warnings and contraindications were not available in the compiled data. Please refer to the package insert for full safety information.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has a high model score but no clinical trials and no publication that directly studies captopril in malignant hypertensive renal disease. The evidence level is therefore L5, and the mechanistic argument has not been tested.

**To proceed, the following is needed:**
- Clinical or well-designed observational data on captopril (or ACE inhibitors) in malignant hypertensive renal disease
- Detailed mechanism-of-action data
- Package insert warnings and contraindications for safety screening, especially renal function, potassium and blood-pressure monitoring in this severely ill population
- Review of the interactions above in the target patient group

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Detailed mechanism-of-action data was not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: captopril prescribing information, Bryant Ranch Prepack](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ccbffd30-4b21-4522-bdb8-abba8d592017) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: captopril prescribing information, American Health Packaging](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=9b54feb0-13cd-46a8-9924-f12880381196) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for DP-Captopril added as a quotation | Added a sourced section | [DP-Captopril — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/d/dpCaptoprilsol.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

