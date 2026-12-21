---
layout: default
title: Fluorouracil Sodium
parent: Model Prediction Only (L5)
nav_order: 241
evidence_level: L5
indication_count: 10
drugbank_id: DB00544
monitor_inn: "Fluorouracil"
predicted_indications: ["botryoid-type embryonal rhabdomyosarcoma of the vagina", "rhabdomyosarcoma (disease)", "parameningeal embryonal rhabdomyosarcoma", "embryonal extrahepatic bile duct rhabdomyosarcoma", "prostate embryonal rhabdomyosarcoma", "extrahepatic bile duct rhabdomyosarcoma", "liver sarcoma", "sickle cell-hemoglobin E disease syndrome", "sickle cell-hemoglobin d disease syndrome", "hereditary persistence of fetal hemoglobin-sickle cell disease syndrome"]
last_modified_at: 2026-12-22
description: "Fluorouracil Sodium: predicted new indication Botryoid-type embryonal rhabdomyosarcoma of the vagina (evidence level L5). In New Zealand: 5 Pharmac Schedule items"
---

# Fluorouracil Sodium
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

## Fluorouracil Sodium: Botryoid-type embryonal rhabdomyosarcoma of the vagina
{: .text-alpha }

## One-Sentence Summary

Fluorouracil sodium is a fluoropyrimidine antimetabolite chemotherapy that is already marketed in New Zealand.
The TxGNN model predicts it may be effective for **botryoid-type embryonal rhabdomyosarcoma of the vagina**.
No clinical trials or publications were found for this disease, so the prediction currently rests on the model score alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Botryoid-type embryonal rhabdomyosarcoma of the vagina |
| TxGNN Prediction Score | 0.9975 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (5 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 5 |
| Number of Authorizations | 5 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for fluorouracil sodium: "Fluorouracil is a nucleoside metabolic inhibitor that interferes with the synthesis of deoxyribonucleic acid (DNA) and to a lesser extent inhibits the formation of ribonucleic acid (RNA); these affect rapidly growing cells and may lead to cell death. Fluorouracil is converted to three main active metabolites: 5-fluoro-2′-deoxyuridine-5′-monophosphate (FdUMP), 5-fluorouridine-5′triphosphate (FUTP) and 5-fluoro-2′-deoxyuridine-5′-triphosphate (FdUTP)." ([DailyMed: Favlyxa (fluorouracil) prescribing information, Avyxa Pharma, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1daf714b-704c-4bcc-b6e0-6f0eb2bfe66b), label version 2026-10-23; accessed 2026-12-21.) Based on general pharmacology, fluorouracil inhibits thymidylate synthase. It is also incorporated into RNA and DNA, which disrupts the growth of rapidly dividing cells. In principle, this could affect the proliferating cells of a sarcoma such as embryonal rhabdomyosarcoma.

This is a mechanistic argument only. No study retrieved for this report examines fluorouracil in this tumour subtype. The high score probably reflects the model's association between the drug and rhabdomyosarcoma-type diseases in general, not disease-specific evidence. Standard rhabdomyosarcoma regimens are also not built around fluorouracil. Any use would therefore need a clear rationale and a defined comparator.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2370123 | Baxter | Fluorouracil | Inj 1 mg for ECP | Yes |
| 2618427 | Fluorouracil Accord | Fluorouracil | Inj 50 mg per ml, 100 ml vial | Yes |
| 2618435 | Fluorouracil Accord | Fluorouracil | Inj 50 mg per ml, 20 ml vial | Yes |
| 2674092 | Fluorouracil Accord | Fluorouracil | Inj 50 mg per ml, 50 ml vial | Yes |
| 253065 | Efudix | Fluorouracil sodium | Crm 5% | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

Fluorouracil is marketed in New Zealand. The full licence list is generated separately from the local regulatory records.

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Conventional cytotoxic (fluoropyrimidine antimetabolite) |
| Myelosuppression Risk | Medium to high with systemic (injection) use; neutropenia and thrombocytopenia are the main concerns. Topical use carries much lower systemic exposure. |
| Emetogenicity Classification | Low to medium for systemic use |
| Monitoring Items | Complete blood count with differential, liver and renal function, electrolytes |
| Handling Protection | Injectable forms must be handled under cytotoxic drug handling regulations. Please refer to the package insert for details. |

## Safety Considerations

Please refer to the package insert for safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is supported only by a model score (0.9975). No clinical trials or publications address this disease, so the evidence level is L5. Fluorouracil's established place as a marketed cytotoxic drug does not by itself show benefit in this rare tumour subtype. Its myelosuppression risk also calls for a clear rationale before any further work.

**To proceed, the following is needed:**
- Disease-specific evidence, such as case series, registry data or trials in rhabdomyosarcoma that include fluorouracil
- Mechanism of action data from a curated source such as DrugBank
- Warnings and contraindications from the Medsafe package insert, to allow a formal safety screen
- A defined comparator against standard rhabdomyosarcoma regimens and a rationale for the route of administration

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Currently, detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Favlyxa (fluorouracil) prescribing information, Avyxa Pharma, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1daf714b-704c-4bcc-b6e0-6f0eb2bfe66b) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

