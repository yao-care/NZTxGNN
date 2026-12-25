---
layout: default
title: Nintedanib
parent: Model Prediction Only (L5)
nav_order: 322
evidence_level: L5
indication_count: 3
last_modified_at: 2026-11-24
monitor_inn: "NINTEDANIB"
predicted_indications: ["dermatofibrosarcoma protuberans", "liposarcoma", "ovarian myxoid liposarcoma"]
description: "Nintedanib: predicted new indication Dermatofibrosarcoma protuberans (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Nintedanib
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

## Nintedanib: Dermatofibrosarcoma protuberans
{: .text-alpha }

## One-Sentence Summary

Nintedanib was originally used to treat idiopathic pulmonary fibrosis and non-small cell lung cancer.
The TxGNN model predicts it may be effective for **dermatofibrosarcoma protuberans (DFSP)**,
but there are currently **no registered clinical trials** and only **1 publication** (a class-level review) supporting this direction.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Dermatofibrosarcoma protuberans |
| TxGNN Prediction Score | 0.9915 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for nintedanib: "Nintedanib is a small molecule that inhibits multiple receptor tyrosine kinases (RTKs) and non-receptor tyrosine kinases (nRTKs). Nintedanib inhibits the following RTKs: platelet-derived growth factor receptor (PDGFR) α and β, fibroblast growth factor receptor (FGFR) 1-3, vascular endothelial growth factor receptor (VEGFR) 1-3, colony stimulating factor 1 receptor (CSF1R), and Fms-like tyrosine kinase-3 (FLT-3)." ([DailyMed: Nintedanib Capsules, 100 Mg And 150 Mg (nintedanib) prescribing information, EXELAN PHARMACEUTICALS INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=60d8104e-cb6c-4f4f-8159-95ed57346ffa), label version 2026-04-21; accessed 2026-11-19.) Based on general pharmacological knowledge (not verified against the compiled data), nintedanib is a multi-target tyrosine kinase inhibitor acting on PDGFR alpha/beta, VEGFR 1-3 and FGFR 1-3.

DFSP is driven by the COL1A1-PDGFB fusion, which causes constitutive PDGFR-beta activation. Inhibiting PDGFR is therefore a biologically plausible approach. The one retrieved publication is a review of small-molecule PDGFR inhibitors in neoplastic disorders. It offers indirect, class-level support and contains no nintedanib-specific clinical data.

Imatinib is the established PDGFR-directed therapy for DFSP, so nintedanib would need to show a rationale beyond it, such as activity after imatinib resistance.

Two other predictions, liposarcoma (score 0.9913) and ovarian myxoid liposarcoma (score 0.9912), have no trials or literature behind them. They are computational predictions only. The scores come from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence. Both are at evidence level L5 with a recommendation of Hold.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [29408302](https://pubmed.ncbi.nlm.nih.gov/29408302/) | 2018 | Review | Pharmacological Research | Reviews the role of small-molecule PDGFR inhibitors in neoplastic disorders; indirect class-level support only, no nintedanib-specific data |

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2553694 | Ofev | Nintedanib | Cap 100 mg | Yes |
| 2553708 | Ofev | Nintedanib | Cap 150 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-lsmpc-20261225-nintedanib-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Ofev, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Non-small cell lung cancer (NSCLC)
> OFEV is indicated in combination with docetaxel for the treatment of patients with locally advanced, metastatic or recurrent non-small cell lung cancer (NSCLC) of adenocarcinoma tumour histology after failure of first line chemotherapy.

Source: [Ofev — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/o/ofevcap.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2553694; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-nintedanib-1 -->

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Targeted therapy (tyrosine kinase inhibitor), based on general pharmacological knowledge |
| Myelosuppression Risk | Please refer to the package insert warnings and precautions |
| Emetogenicity Classification | Please refer to the package insert warnings and precautions |
| Monitoring Items | Please refer to the package insert warnings and precautions |
| Handling Protection | Please refer to the package insert warnings and precautions |

---

<!-- review:begin nz-pk-20261224-nintedanib-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for nintedanib. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Nintedanib reached maximum plasma concentrations approximately 2 to 4 hours after oral administration as a soft gelatin capsule under fed conditions. The absolute bioavailability of a 100 mg dose was 4.7% (90% CI: 3.62 to 6.08) in healthy volunteers." |
| Distribution | "Nintedanib follows bi-phasic disposition kinetics. After intravenous infusion, a high volume of distribution which was larger than total body volume (V ss: 1050 L) was observed." |
| Elimination | "The effective half-life of nintedanib in patients with IPF was 9.5 hours (gCV 31.9%). Total plasma clearance after intravenous infusion was high (CL: 1390 mL/min; gCV 28.8%)." |
| Excretion | "The major route of elimination of drug-related radioactivity after oral administration of [ 14 C] nintedanib was via fecal/biliary excretion (93.4% of dose), and the majority of nintedanib capsules was excreted as BIBF 1202. The contribution of renal excretion to the total clearance was low (0.65% of dose)." |

Source: [DailyMed: nintedanib prescribing information, Sandoz Inc](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=751c3473-35d6-47d6-b405-af16a989716c), label version 2026-01-20; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-nintedanib-1 -->

## Safety Considerations

- **Drug Interactions**: 100 interactions were identified in the DDI database. The entries listed in the data compiled for this report are mostly Moderate, and one is Major:
  - **Major**: Dexamethasone
  - **Moderate, bleeding-related (antiplatelet/anticoagulant/thrombolytic agents)**: acetylsalicylic acid, clopidogrel, cilostazol, dipyridamole, cangrelor, abciximab, apixaban, betrixaban, dalteparin, bivalirudin, desirudin, antithrombin III, alteplase, caplacizumab, defibrotide
  - **Moderate, other**: clarithromycin, cobicistat, naltrexone, rolapitant

For other safety information (warnings and contraindications), please refer to the package insert. It could not be retrieved for this report.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction score is high, and PDGFR-beta activation in DFSP gives a plausible mechanism. However, there are no clinical trials and no nintedanib-specific publications, and imatinib is already the established targeted therapy.

<!-- review:begin nz-lic-20261106-nintedanib-1 -->

> **Review correction (2026-11-06)**: Originally stated: "However, there are no clinical trials and no nintedanib-specific publications, and imatinib is already the established targeted therapy. In addition, nintedanib is marketed in New Zealand, with 2 valid licences of 2." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-nintedanib-1 -->

**To proceed, the following is needed:**
- Nintedanib-specific preclinical or clinical data in DFSP, especially in imatinib-resistant disease
- Verified mechanism of action data from DrugBank
- The Medsafe package insert (warnings and contraindications), which is required before safety screening
- Clarification of the New Zealand supply and regulatory pathway for this use

<!-- review:begin nz-lic-20261106-nintedanib-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of the New Zealand supply and regulatory pathway for this use, since the drug is marketed with 2 valid licences of 2" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-nintedanib-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "In addition, nintedanib is marketed in New Zealand, with 2 valid licences of 2" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "since the drug is marketed with 2 valid licences of 2" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data for nintedanib is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Nintedanib Capsules, 100 Mg And 150 Mg (nintedanib) prescribing information, EXELAN PHARMACEUTICALS INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=60d8104e-cb6c-4f4f-8159-95ed57346ffa) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Elimination, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: nintedanib prescribing information, Sandoz Inc](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=751c3473-35d6-47d6-b405-af16a989716c) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Ofev added as a quotation | Added a sourced section | [Ofev — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/o/ofevcap.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

