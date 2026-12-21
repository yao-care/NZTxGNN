---
layout: default
title: Heparin Sodium
parent: Model Prediction Only (L5)
nav_order: 262
evidence_level: L5
indication_count: 2
drugbank_id: DB01109
monitor_inn: "Heparin"
predicted_indications: ["thrombophilia due to protein C deficiency, autosomal recessive", "primary release disorder of platelets"]
last_modified_at: 2026-12-22
description: "Heparin Sodium: predicted new indication Thrombophilia due to protein C deficiency, autosomal recessive (evidence level L5). In New Zealand: 5 Pharmac Schedule items"
---

# Heparin Sodium
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **2** 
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

## Heparin Sodium: Thrombophilia due to protein C deficiency, autosomal recessive
{: .text-alpha }

## One-Sentence Summary

Heparin sodium is an injectable anticoagulant that is already marketed in New Zealand. The TxGNN model predicts it may be useful for **thrombophilia due to protein C deficiency, autosomal recessive**. **No clinical trials or publications** in the data compiled for this report directly study this use, so the prediction rests on the model alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Thrombophilia due to protein C deficiency, autosomal recessive |
| TxGNN Prediction Score | 0.9929 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (5 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 5 |
| Number of Authorizations | 5 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for heparin sodium: "Heparin interacts with the naturally occurring plasma protein, antithrombin III, to induce a conformational change, which markedly enhances the serine protease activity of antithrombin III, thereby inhibiting the activated coagulation factors involved in the closing sequence, particularly Xa and IIa. Small amounts of heparin inhibit Factor Xa, and larger amounts inhibit thrombin (Factor IIa)." ([DailyMed: Heparin Sodium And Dextrose (heparin sodium) prescribing information, Hospira, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=eede8a0c-5ae6-4166-84b3-12081405f08e), label version 2026-11-24; accessed 2026-12-21.) From general pharmacology, heparin enhances antithrombin activity and thereby inhibits thrombin and factor Xa.

Protein C deficiency removes a key natural brake on blood clotting and leaves the body prone to excessive clotting. In principle, a drug that suppresses the clotting cascade through another route, as heparin does, could offset part of this effect. This is the theoretical basis for the model's prediction.

This link is only theoretical. No trial or publication supplied for this report tests heparin in this condition. Severe forms of protein C deficiency, such as neonatal purpura fulminans, are usually managed with protein C replacement together with anticoagulation. The data compiled here do not show what role heparin would play. The high score is a computational output and should not be read as clinical proof.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2339897 | Pfizer | Heparin sodium | Inj 1,000 iu per ml, 5 ml ampoule | Yes |
| 2717840 | Wockhardt | Heparin sodium | Inj 10 iu per ml, 5 ml ampoule (flushing solution) | Yes |
| 333085 | Hospira | Heparin sodium | Inj 25,000 iu per ml, 0.2 ml | Yes |
| 2034255 | Hospira | Heparin sodium | Inj 5,000 iu per ml, 1 ml | Yes |
| 2339889 | Pfizer | Heparin sodium | Inj 5,000 iu per ml, 5 ml ampoule | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

Please refer to the package insert for safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction score is high, but there are no clinical trials or publications on this disease, so the evidence level is L5. The mechanistic link is theoretical, and standard management of this condition does not rely on heparin as supported by the data compiled here.

**To proceed, the following is needed:**
- Clinical or observational evidence that directly studies heparin in protein C deficiency
- Mechanism of action data to support the mechanistic link
- Safety information from the Medsafe package inserts (warnings, contraindications, interactions) for a safety screen
- Specialist haematology input on how heparin would fit alongside protein C replacement and other standard therapy

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Heparin Sodium And Dextrose (heparin sodium) prescribing information, Hospira, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=eede8a0c-5ae6-4166-84b3-12081405f08e) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

