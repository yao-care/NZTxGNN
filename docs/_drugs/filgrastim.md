---
layout: default
title: Filgrastim
parent: Model Prediction Only (L5)
nav_order: 200
evidence_level: L5
indication_count: 10
last_modified_at: 2026-11-24
monitor_inn: "FILGRASTIM"
predicted_indications: ["primary release disorder of platelets", "pseudo-von Willebrand disease", "Glanzmann thrombasthenia", "Scott syndrome", "hemorrhagic disorder due to a constitutional thrombocytopenia", "bleeding diathesis due to a collagen receptor defect", "C1 inhibitor deficiency", "serpinopathy with toxic serpin polymerization", "fetal and neonatal alloimmune thrombocytopenia", "platelet-type bleeding disorder"]
description: "Filgrastim: predicted new indication Primary release disorder of platelets (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Filgrastim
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

## Filgrastim: Primary release disorder of platelets
{: .text-alpha }

## One-Sentence Summary

Filgrastim (G-CSF) was originally used to treat chronic neutropenia conditions, including severe congenital neutropenia, constitutional neutropenia, and cyclic hematopoiesis.
The TxGNN model predicts it may be effective for **primary release disorder of platelets**, but **no clinical trials or publications** currently support this specific prediction.
This is a model-only prediction with no direct supporting evidence.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Primary release disorder of platelets |
| TxGNN Prediction Score | 1.0000 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for filgrastim: "Colony-stimulating factors are glycoproteins which act on hematopoietic cells by binding to specific cell surface receptors and stimulating proliferation‚ differentiation commitment‚ and some end-cell functional activation. Endogenous G-CSF is a lineage-specific colony-stimulating factor that is produced by monocytes‚ fibroblasts, and endothelial cells." ([DailyMed: Releuko (filgrastim) prescribing information, Amneal Pharmaceuticals LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=74e1ec6e-1630-4654-895c-2bd355f939e7), label version 2026-11-10; accessed 2026-11-19.) Based on known information, filgrastim is a granulocyte colony-stimulating factor (G-CSF) that acts on the granulocytic lineage through the G-CSF receptor. Its efficacy in neutropenia conditions is established.

The link to primary release disorder of platelets is weak. This is a platelet secretion defect, and there is no established mechanistic connection to G-CSF signalling. The high score from the TxGNN model (deep learning) may reflect similarities the model learned between related diseases, not biological evidence.

The same pattern appears in the other top-ranked predictions, such as pseudo-von Willebrand disease, Glanzmann thrombasthenia and Scott syndrome. Each is a platelet-intrinsic or unrelated disorder with no plausible G-CSF mechanism. The prediction should be treated as a hypothesis only.

---

## Clinical Trial Evidence

Currently no related clinical trials are registered for the top predicted indication.

For reference, seven trials were matched to a related prediction, platelet-type bleeding disorder (rank 10). All are haematopoietic stem cell transplantation protocols in which filgrastim is likely a supportive agent for mobilization or engraftment. They do not test filgrastim for platelet disorders and are graded low relevance.

<!-- review:begin nz-lic-20261106-filgrastim-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Both New Zealand authorizations are cancelled, and no approved indication text is available." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-filgrastim-1 -->

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT00296023](https://clinicaltrials.gov/study/NCT00296023) | NA | Completed | 25 | Low-dose allogeneic stem cell transplant in high-risk low-grade haematologic malignancies |
| [NCT00004232](https://clinicaltrials.gov/study/NCT00004232) | Phase 1 | Completed | Not reported | CD34-enriched stem cells to augment bone marrow in allogeneic transplant |
| [NCT00054236](https://clinicaltrials.gov/study/NCT00054236) | Phase 1 | Completed | 55 | Multiple cord blood unit transplant after non-myeloablative conditioning |
| [NCT00301912](https://clinicaltrials.gov/study/NCT00301912) | Phase 2 | Withdrawn | 0 | Busulfan and fludarabine preparative regimen; no data |
| [NCT00295997](https://clinicaltrials.gov/study/NCT00295997) | NA | Unknown | 35 | Non-myeloablative transplant with matched unrelated donors |
| [NCT00080925](https://clinicaltrials.gov/study/NCT00080925) | Phase 1 | Completed | 20 | T-cell depleted haploidentical transplant, reduced intensity |
| [NCT00004904](https://clinicaltrials.gov/study/NCT00004904) | Phase 1 | Completed | Not reported | T-cell depleted partially matched donor transplant with CD34 "veto" cells |

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2561956 | Nivestim | Filgrastim | Inj 300 mcg per 0.5 ml prefilled syringe | Yes |
| 2561964 | Nivestim | Filgrastim | Inj 480 mcg per 0.5 ml prefilled syringe | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-pk-20261224-filgrastim-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for filgrastim (listed in the United States as filgrastim-sndz). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "Filgrastim products exhibit nonlinear pharmacokinetics. Clearance is dependent on filgrastim product concentration and neutrophil count: G-CSF receptor-mediated clearance is saturated by high concentration of filgrastim products and is diminished by neutropenia. In addition, filgrastim products are cleared by the kidney. Subcutaneous administration of 3.45 mcg/kg and 11.5 mcg/kg of filgrastim resulted in maximum serum concentrations of 4 and 49 ng/mL‚ respectively‚ within 2 to 8 hours." |

Source: [DailyMed: Zarxio (filgrastim-sndz) prescribing information, Sandoz Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=c0d1c22b-566b-4776-bdbf-00f96dad0cae), label version 2026-12-02; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-filgrastim-1 -->

<!-- review:begin nz-lsmpc-20261225-filgrastim-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Nivestim, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Established Cytotoxic Chemotherapy
> Nivestim is indicated for reduction in the duration of neutropenia and the incidence of febrile neutropenia in patients treated with established cytotoxic chemotherapy for malignancy (with the exception of chronic myeloid leukaemia and myelodysplastic syndromes) and for the reduction in the duration of neutropenia and its clinical sequelae in patients undergoing myeloablative therapy followed by bone marrow transplantation considered to be at increased risk of prolonged severe neutropenia. The safety and efficacy of filgrastim are similar in adults and children receiving cytotoxic chemotherapy.

Source: [Nivestim — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/n/nivestiminj.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2561956; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-filgrastim-1 -->

## Safety Considerations

- **Drug Interactions**: 100 interactions were recorded, and the 20 reviewed are all rated Moderate. They include:
  - Radiopharmaceuticals and radioimmunotherapy: iobenguane (I-131), fludeoxyglucose (18F), ibritumomab tiuxetan, tositumomab, tositumomab (I-131)
  - Cytotoxic and antineoplastic agents: paclitaxel, mercaptopurine, trimetrexate, azacitidine, bendamustine, altretamine, arsenic trioxide, abemaciclib
  - Others: levamisole, acalabrutinib, aldesleukin, alemtuzumab, asparaginase (E. coli), avapritinib, belantamab mafodotin

Please refer to the package insert for warnings and contraindications, as these were not available in the data compiled for this report.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests on a model score alone (L5). There are no trials or publications for primary release disorder of platelets, and no plausible mechanism links G-CSF to a platelet secretion defect.

**To proceed, the following is needed:**
- Mechanism of action data for filgrastim, and a biological rationale connecting G-CSF signalling to platelet release function
- Preclinical or clinical evidence in platelet release disorders
- Medsafe package insert warnings and contraindications for a safety screen
- Clarification of the market situation

<!-- review:begin nz-lic-20261106-filgrastim-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of the market situation, since both licences are cancelled" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-filgrastim-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Both New Zealand authorizations are cancelled, and no approved indication text is available" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "since both licences are cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Releuko (filgrastim) prescribing information, Amneal Pharmaceuticals LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=74e1ec6e-1630-4654-895c-2bd355f939e7) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Zarxio (filgrastim-sndz) prescribing information, Sandoz Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=c0d1c22b-566b-4776-bdbf-00f96dad0cae) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Nivestim added as a quotation | Added a sourced section | [Nivestim — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/n/nivestiminj.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

