---
layout: default
title: Siltuximab
parent: Model Prediction Only (L5)
nav_order: 423
evidence_level: L5
indication_count: 8
last_modified_at: 2026-11-24
monitor_inn: "SILTUXIMAB"
predicted_indications: ["extracutaneous mastocytoma", "hepatic infarction", "hepatic veno-occlusive disease", "peliosis hepatis", "Kaposi's sarcoma (disease)", "autosomal recessive familial Mediterranean fever", "aggressive systemic mastocytosis", "autosomal dominant familial periodic fever"]
description: "Siltuximab: predicted new indication Extracutaneous mastocytoma (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Siltuximab
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **8** 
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

## Siltuximab: Extracutaneous mastocytoma
{: .text-alpha }

## One-Sentence Summary

Siltuximab is an anti-IL-6 monoclonal antibody, originally used for Castleman disease.
The TxGNN model predicts it may be effective for **extracutaneous mastocytoma**,
but there are currently **0 clinical trials** and **0 publications** supporting this prediction, so it rests on model prediction alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Extracutaneous mastocytoma |
| TxGNN Prediction Score | 0.9964 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

Siltuximab is a chimeric monoclonal antibody that blocks interleukin-6 (IL-6). According to the Mechanism of Action section of the US FDA-approved prescribing information for siltuximab: "Siltuximab binds human IL-6 and prevents the binding of IL-6 to both soluble and membrane-bound IL-6 receptors. IL-6 has been shown to be involved in diverse normal physiologic processes such as induction of immunoglobulin secretion." ([DailyMed: Sylvant (siltuximab) prescribing information, Recordati Rare Diseases, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=8d663642-f52e-49c0-a023-2da083fdfc0b), label version 2024-08-27; accessed 2026-11-19.) However, its class is well known, and its efficacy in Castleman disease, a lymphoproliferative disorder driven by IL-6, is the basis of its original use.

The link between Castleman disease and extracutaneous mastocytoma is weak. IL-6 may play a role in mast cell biology, and IL-6 is elevated in mastocytosis, but mast cell neoplasms are driven mainly by other pathways (such as KIT mutations). No direct mechanistic link is supported by the available data, so this connection is speculative.

The high TxGNN score (0.9964) is a computational prediction only. It is not backed by clinical or literature evidence and should be treated as a hypothesis for investigation.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2500663 | Sylvant | Siltuximab | Inj 100 mg vial | Yes |
| 2500655 | Sylvant | Siltuximab | Inj 400 mg vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-siltuximab-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for siltuximab. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Distribution | "Following SYLVANT administration (11 mg/kg, once every 3 weeks as 1-hour intravenous infusion) in patients with multicentric Castleman's disease, the maximum serum siltuximab concentration (C max ) occurred close to the end of infusion. At steady state, the serum mean C max value for siltuximab is 332 mcg/mL (42% CV), and the serum mean predose trough value is 84 mcg/mL (78% CV)." |
| Elimination | "Based on the population pharmacokinetic analysis, the clearance of siltuximab in patients is 0.23 L/day (51% CV). Based on population pharmacokinetic analysis (n=378), body weight was identified as the only statistically significant covariate for siltuximab clearance." |

Source: [DailyMed: Sylvant (siltuximab) prescribing information, Recordati Rare Diseases, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=8d663642-f52e-49c0-a023-2da083fdfc0b), label version 2024-08-27; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-siltuximab-1 -->

<!-- review:begin nz-lsmpc-20261225-siltuximab-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Sylvant, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> SYLVANT is indicated for the treatment of adult patients with multicentric Castleman’s disease (MCD) who are human immunodeficiency virus (HIV) negative and human herpesvirus-8 (HHV-
> 8) negative.

Source: [Sylvant — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/s/sylvantinf.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2500655; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-siltuximab-1 -->

## Safety Considerations

- **Drug Interactions**: 100 interactions were identified in the interaction screening; the first 20 returned include one **Major** interaction and many Moderate ones.
  - **Major**: Deferiprone
  - **Moderate**: Simvastatin, apixaban, warfarin, rivaroxaban, dicoumarol, lidocaine, hydrocodone, theophylline, roflumilast, aminophylline, oxtriphylline, tacrolimus, fentanyl, nifedipine, tetanus toxoid vaccine
  - **Minor**: Zinc salts (sulfate, acetate, gluconate, chloride)
  - A plausible explanation is that IL-6 blockade can normalise suppressed CYP450 enzyme activity, altering exposure to drugs with a narrow therapeutic index (for example warfarin, theophylline, tacrolimus). This is not stated in the data and should be confirmed against the product information.

Please refer to the package insert for warnings and contraindications, as this information was not available for this report.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is supported only by the model score, with no clinical trials or publications and a weak mechanistic link.

**To proceed, the following is needed:**
- Mechanistic evidence for IL-6 involvement in mast cell neoplasms, and any preclinical or case-level data
- Package insert warnings and contraindications from Medsafe
- Detailed mechanism of action data
- Review of the other predicted indications. Kaposi's sarcoma has indirect support (shared HHV-8 biology with HHV-8-associated Castleman disease, L4, "Research Question"), and may be a better candidate to prioritise than the top-ranked prediction.

<!-- review:begin nz-lic-20261106-siltuximab-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Detailed mechanism of action data / Clarification of availability, since both New Zealand licences are cancelled" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-siltuximab-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Clarification of availability, since both New Zealand licences are cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Sylvant (siltuximab) prescribing information, Recordati Rare Diseases, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=8d663642-f52e-49c0-a023-2da083fdfc0b) |
| 2026-12-24 | Pharmacokinetics section added (Distribution, Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Sylvant (siltuximab) prescribing information, Recordati Rare Diseases, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=8d663642-f52e-49c0-a023-2da083fdfc0b) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Sylvant added as a quotation | Added a sourced section | [Sylvant — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/s/sylvantinf.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

