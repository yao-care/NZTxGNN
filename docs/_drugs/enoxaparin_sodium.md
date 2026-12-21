---
layout: default
title: Enoxaparin Sodium
parent: Model Prediction Only (L5)
nav_order: 201
evidence_level: L5
indication_count: 1
drugbank_id: DB01225
monitor_inn: "Enoxaparin"
predicted_indications: ["thrombophilia due to protein C deficiency, autosomal recessive"]
last_modified_at: 2026-12-22
description: "Enoxaparin Sodium: predicted new indication Thrombophilia due to protein C deficiency, autosomal recessive (evidence level L5). In New Zealand: 14 Pharmac Schedule items"
---

# Enoxaparin Sodium
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **1** 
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

## Enoxaparin Sodium: Thrombophilia due to protein C deficiency, autosomal recessive
{: .text-alpha }

## One-Sentence Summary

Enoxaparin sodium is a low-molecular-weight heparin anticoagulant.
The TxGNN model predicts it may be useful for **thrombophilia due to protein C deficiency, autosomal recessive**,
but **no clinical trials or publications** were found in the data compiled for this report, so this prediction rests on model output and mechanistic reasoning alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Thrombophilia due to protein C deficiency, autosomal recessive |
| TxGNN Prediction Score | 0.9958 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (14 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 14 |
| Number of Authorizations | 14 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for enoxaparin sodium: "Enoxaparin is a low molecular weight heparin which has antithrombotic properties." ([DailyMed: Lovenox (enoxaparin sodium) prescribing information, Sanofi-Aventis U.S. LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5017a927-2a24-4f27-89f9-27c805bf7d59), label version 2026-05-28; accessed 2026-12-21.) Based on general knowledge of the drug class, enoxaparin is a low-molecular-weight heparin. It enhances antithrombin activity and inhibits factor Xa, and to a lesser degree thrombin.

In protein C deficiency, the body's natural protein C anticoagulant pathway is weakened. Thrombin generation is therefore less restrained and the tendency to form clots rises. An anticoagulant that reduces thrombin generation gives a plausible biological reason to consider this drug for thrombotic management in this condition. Anticoagulation is already used in clinical practice for thrombosis in protein C deficiency.

This link is mechanistic and class-level only. The very high score (0.9958) is a computational prediction, not clinical evidence. There is also an important limitation. The autosomal recessive (homozygous or compound heterozygous) form, such as neonatal purpura fulminans, usually needs protein C concentrate or plasma replacement. Heparins act through antithrombin and do not correct the protein C pathway defect, so the role of enoxaparin in this severe form is uncertain.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2581906 | Clexane | Enoxaparin sodium | Inj 100 mg in 1 ml syringe | Yes |
| 2733005 | Clexane | Enoxaparin sodium | Inj 100 mg in 1 ml syringe | Yes |
| 2581914 | Clexane Forte | Enoxaparin sodium | Inj 120 mg in 0.8 ml syringe | Yes |
| 2733013 | Clexane Forte | Enoxaparin sodium | Inj 120 mg in 0.8 ml syringe | Yes |
| 2581922 | Clexane Forte | Enoxaparin sodium | Inj 150 mg in 1 ml syringe | Yes |
| 2733021 | Clexane Forte | Enoxaparin sodium | Inj 150 mg in 1 ml syringe | Yes |
| 2581868 | Clexane | Enoxaparin sodium | Inj 20 mg in 0.2 ml syringe | Yes |
| 2732955 | Clexane | Enoxaparin sodium | Inj 20 mg in 0.2 ml syringe | Yes |
| 2581876 | Clexane | Enoxaparin sodium | Inj 40 mg in 0.4 ml syringe | Yes |
| 2732963 | Clexane | Enoxaparin sodium | Inj 40 mg in 0.4 ml syringe | Yes |
| 2581884 | Clexane | Enoxaparin sodium | Inj 60 mg in 0.6 ml syringe | Yes |
| 2732971 | Clexane | Enoxaparin sodium | Inj 60 mg in 0.6 ml syringe | Yes |
| 2581892 | Clexane | Enoxaparin sodium | Inj 80 mg in 0.8 ml syringe | Yes |
| 2732998 | Clexane | Enoxaparin sodium | Inj 80 mg in 0.8 ml syringe | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

Please refer to the package insert for safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is supported only by a model score and a class-level mechanistic argument. No trials or publications directly study enoxaparin in this disease. In the severe autosomal recessive form, protein C replacement is usually the main treatment, so the benefit of enoxaparin is uncertain.

**To proceed, the following is needed:**
- Package insert warnings and contraindications from Medsafe, as safety screening cannot proceed without them
- Mechanism of action data for enoxaparin from DrugBank
- Clinical or observational evidence on enoxaparin in protein C deficiency, separating heterozygous from severe autosomal recessive forms
- Assessment of how enoxaparin would fit alongside protein C replacement therapy

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Detailed mechanism of action data for this specific product are not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Lovenox (enoxaparin sodium) prescribing information, Sanofi-Aventis U.S. LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5017a927-2a24-4f27-89f9-27c805bf7d59) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

