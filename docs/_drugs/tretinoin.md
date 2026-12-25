---
layout: default
title: Tretinoin
parent: Model Prediction Only (L5)
nav_order: 466
evidence_level: L5
indication_count: 9
last_modified_at: 2026-11-19
monitor_inn: "TRETINOIN"
predicted_indications: ["rheumatoid nodulosis", "rheumatoid factor-positive polyarticular juvenile idiopathic arthritis", "juvenile idiopathic arthritis", "juvenile chronic polyarthritis", "juvenile arthritis due to defect in LACC1", "osteoarthritis", "pseudoachondroplasia", "acromesomelic dysplasia, Hunter-Thompson type", "Quinquaud's folliculitis decalvans"]
description: "Tretinoin: predicted new indication Rheumatoid nodulosis (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Tretinoin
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

## Tretinoin: Rheumatoid nodulosis
{: .text-alpha }

## One-Sentence Summary

Tretinoin is a retinoid originally used for acne, acute promyelocytic leukaemia, acquired keratosis and palmoplantar keratoderma.
The TxGNN model predicts it may be effective for **rheumatoid nodulosis**,
but there are **0 clinical trials** and **0 relevant publications** supporting this direction, so the prediction rests on the model alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Rheumatoid nodulosis |
| TxGNN Prediction Score | 0.9984 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for tretinoin: "Tretinoin induces cytodifferentiation and decreased proliferation of APL cells in culture and in vivo. In APL patients, tretinoin treatment produces an initial maturation of the primitive promyelocytes derived from the leukemic clone, followed by a repopulation of the bone marrow and peripheral blood by normal, polyclonal hematopoietic cells in patients achieving complete remission (CR)." ([DailyMed: tretinoin prescribing information, Par Health USA, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=9c4ae9d9-c2a0-4995-a27a-e3f0f0284db9), label version 2026-08-20; accessed 2026-11-19.) Based on known information, tretinoin is a retinoid (a vitamin A derivative) whose efficacy in acne, keratinisation disorders and acute promyelocytic leukaemia is established. Mechanistically, retinoids may modulate immune cell differentiation and inflammatory signalling, which could plausibly relate to rheumatoid-type inflammation.

No data compiled for this report directly supports that link. The high score comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence. The other top predictions (juvenile idiopathic arthritis variants, osteoarthritis, rare skeletal dysplasias, and folliculitis decalvans) all have the same evidence level (L5, model prediction only). Of these, folliculitis decalvans is the most biologically plausible, given tretinoin's established use in follicular and keratinisation disorders. It is still an unvalidated hypothesis.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available for rheumatoid nodulosis.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 235229 | Vesanoid | Tretinoin | Cap 10 mg | Yes |
| 2358751 | ReTrieve | Tretinoin | Crm 0.5 mg per g | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-tretinoin-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Vesanoid, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Vesanoid should be used for induction of remission in acute promyelocytic leukaemia (APL; FAB classification AML-M3). Previously untreated patients as well as patients who relapse after or are refractory to standard chemotherapy (anthracycline and cytosine arabinoside or equivalent therapies) may be treated with tretinoin. Following complete remission, consolidation full-dose chemotherapy should be employed. The addition of chemotherapy to tretinoin improves the chance of longer survival as this combination reduces the risk of relapse as compared to chemotherapy alone.

Source: [Vesanoid — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/v/Vesanoidcap.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 235229; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-tretinoin-1 -->

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Differentiation-inducing retinoid (targeted therapy) used in acute promyelocytic leukaemia; not a conventional cytotoxic |
| Myelosuppression Risk | Please refer to the package insert warnings and precautions |
| Emetogenicity Classification | Please refer to the package insert warnings and precautions |
| Monitoring Items | Please refer to the package insert warnings and precautions (typically blood counts, liver function and lipids for systemic use) |
| Handling Protection | Please refer to the package insert warnings and precautions |

<!-- review:begin nz-pk-20261224-tretinoin-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for tretinoin. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Time to reach peak concentration was between 1 and 2 hours. The absolute bioavailability of tretinoin capsules was approximately 50%." |
| Distribution | "The apparent volume of distribution of tretinoin has not been determined. Protein binding is greater than 95%, predominately to albumin." |
| Elimination | "The terminal elimination half-life of tretinoin following initial dosing is 0.5 to 2 hours in patients with APL." |
| Metabolism | "Tretinoin induced its own metabolism with plasma concentrations after 1 week of continuous therapy decreased to one-third of their day 1 values. Tretinoin is metabolized by cytochrome P450 enzymes, CYP3A4, 2C8, and 2E and undergoes glucuronidation by UGT2B7." |
| Excretion | "Following administration of radiolabeled tretinoin 2.75 mg and 50 mg (0.53 to 9.6 times the approved recommended dosage based on 1.7 m 2 ), approximately 63% of radioactivity was recovered in the urine within 72 hours and 31% appeared in the feces within 6 days." |

Source: [DailyMed: tretinoin prescribing information, American Health Packaging](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=b22d5a07-623a-4645-b87d-a151b86da8d5), label version 2026-11-16; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-tretinoin-1 -->

## Safety Considerations

- **Disease associations flagged in the knowledge graph (not label text):** sunburn, anxiety and other neurotic or mental disorders (including psychotic, schizophreniform and schizoaffective disorders), dysthymic disorder, kidney disease, liver disease, gallbladder disease, pancreatitis, congestive heart failure, adrenocortical insufficiency and Addison disease, Crohn disease and inflammatory bowel disease, atopic eczema, osteoporosis (including postmenopausal), cutaneous T-cell lymphomas (mycosis fungoides and variants), diabetes mellitus and diabetic ketoacidosis, and pyoureter.
- **Drug interactions:** 100 interactions were found in total. Major-level interactions include **doxycycline, tetracycline, minocycline** and **vitamin A**. Moderate-level interactions include **aprepitant, clarithromycin** and **naltrexone**. One minor interaction is levofloxacin. Others, such as proton pump inhibitors and corticosteroids, have unclassified severity.
- **Paediatric and skeletal concerns:** systemic retinoids carry teratogenicity, bone and growth risks. These are relevant to the juvenile arthritis and skeletal dysplasia predictions.

For labelled warnings and contraindications, please refer to the package insert.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction for rheumatoid nodulosis has a very high model score but no supporting trials or literature (L5).

**To proceed, the following is needed:**
- Mechanism of action data and a specific mechanistic link to rheumatoid nodulosis
- Preclinical or clinical evidence in rheumatoid nodulosis or related autoimmune arthritis
- Medsafe package insert warnings and contraindications
- Evaluation of whether any topical or other route is feasible for the target condition
- If a lead is wanted, a separate evaluation of folliculitis decalvans, the most plausible predicted dermatological indication

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: tretinoin prescribing information, Par Health USA, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=9c4ae9d9-c2a0-4995-a27a-e3f0f0284db9) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Elimination, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: tretinoin prescribing information, American Health Packaging](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=b22d5a07-623a-4645-b87d-a151b86da8d5) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Vesanoid added as a quotation | Added a sourced section | [Vesanoid — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/v/Vesanoidcap.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

