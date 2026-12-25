---
layout: default
title: Desmopressin
parent: Model Prediction Only (L5)
nav_order: 141
drugbank_id: DB00035
evidence_level: L5
indication_count: 6
monitor_inn: "DESMOPRESSIN"
predicted_indications: ["congenital prothrombin deficiency", "inherited thrombophilia", "Glanzmann thrombasthenia", "primary release disorder of platelets", "Scott syndrome", "flood factor deficiency"]
last_modified_at: 2026-11-19
description: "Desmopressin: predicted new indication congenital prothrombin deficiency (evidence level L5). In New Zealand: 5 Pharmac Schedule items"
---

# Desmopressin
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **6** 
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

## Desmopressin: synthetic vasopressin analogue (V2 receptor agonist) → congenital prothrombin deficiency
{: .text-alpha }

## One-Sentence Summary

Desmopressin is a synthetic analogue of vasopressin that raises plasma von Willebrand factor and factor VIII levels.
The TxGNN model predicts it may be effective for **congenital prothrombin deficiency**, but the data compiled for this report contain **no clinical trials** and only **1 general review article** that does not directly study this disease.
The evidence is therefore very limited.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | congenital prothrombin deficiency |
| TxGNN Prediction Score | 0.9970 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (5 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 5 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for desmopressin: "Desmopressin acetate increases plasma levels of factor VIII activity in patients with hemophilia and von Willebrand's disease Type I. The antidiuretic effects of desmopressin acetate are mediated by stimulation of vasopressin 2 (V2) receptors, thereby increasing water re-absorption in the kidney, and hence reducing urine production. Desmopressin acetate is a replacement hormone for antidiuretic hormone in the treatment of central diabetes insipidus." ([DailyMed: Ddavp (desmopressin acetate) prescribing information, Ferring Pharmaceuticals Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=651f6fee-a2c7-431b-8d5d-58b156c72244), label version 2022-09-28; accessed 2026-11-19.) From general pharmacology, desmopressin acts on V2 receptors and triggers release of von Willebrand factor and factor VIII from endothelial cells. This is why it is used in bleeding disorders involving those factors.

Prothrombin (factor II) is not known to be released through this pathway, so a direct mechanistic rationale for congenital prothrombin deficiency is weak. The high score most likely reflects the model's closeness to other bleeding disorders rather than a specific mechanism. The only literature item is a 1993 review of treatment options for congenital bleeding disorders. It is general in scope and does not study desmopressin in prothrombin deficiency.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [7684674](https://pubmed.ncbi.nlm.nih.gov/7684674/) | 1993 | Review | Drugs | Overview of rational treatment choices for common inherited bleeding disorders, comparing products for haemophilia A and von Willebrand's disease on safety, efficacy and cost. Does not address prothrombin deficiency specifically. |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2603268 | Minirin Melt | Desmopressin | Wafer 120 mcg | Yes |
| 338192 | Minirin | Desmopressin acetate | Inj 4 mcg per ml, 1 ml | Yes |
| 2702916 | Desmopressin-PH&T | Desmopressin acetate | Nasal spray 10 mcg per dose, 6 ml | Yes |
| 492620 | Minirin | Desmopressin acetate | Tab 100 mcg | Yes |
| 492639 | Minirin | Desmopressin acetate | Tab 200 mcg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-desmopressin-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for desmopressin (listed in the United States as desmopressin acetate). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Elimination | "The geometric mean terminal half-life is 2.8 hours." |
| Metabolism | "Desmopressin is not metabolized by human CYP450 system." |
| Excretion | "After intravenous administration of 2 mcg, 52% of the dose was recovered in the urine within 24 hours as unchanged desmopressin." |

Source: [DailyMed: desmopressin acetate prescribing information, XGen Pharmaceuticals DJB, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1052a869-b64d-655d-e063-6294a90ad0e2), label version 2026-07-24; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-desmopressin-1 -->

<!-- review:begin nz-lsmpc-20261225-desmopressin-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Minirin Melt, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> MINIRIN Melt is indicated for the treatment of central diabetes insipidus.
> MINIRIN Melt is indicated for the treatment of primary nocturnal enuresis in patients (from 5 years of age) with normal ability to concentrate urine.

Source: [Minirin Melt — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/m/minirinmeltwafer.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2603268; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-desmopressin-1 -->

## Safety Considerations

- **Drug Interactions**: 100 interactions were found in the interaction screening. Examples of those rated **Major** include systemic and inhaled corticosteroids: hydrocortisone, triamcinolone, dexamethasone, beclomethasone dipropionate, betamethasone, budesonide, prednisolone and prednisone. **Moderate** examples include epinephrine, loperamide, morphine, opium and chlorpropamide. Acetylsalicylic acid is rated Minor.

Please refer to the package insert for warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has no supporting clinical trials and only one general review that does not study this disease. There is no clear mechanistic link, because prothrombin is not released through the pathway desmopressin acts on. The evidence level is L5.

**To proceed, the following is needed:**
- Mechanism of action data to test whether any plausible link to prothrombin deficiency exists
- Disease-specific studies (case series or trials) of desmopressin in congenital prothrombin deficiency
- Package insert warnings and contraindications, to complete the safety screening
- Safety review for this population, including thrombotic risk and hyponatraemia

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Currently, detailed mechanism of action data is not available in the compiled data" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Ddavp (desmopressin acetate) prescribing information, Ferring Pharmaceuticals Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=651f6fee-a2c7-431b-8d5d-58b156c72244) |
| 2026-12-24 | Pharmacokinetics section added (Elimination, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: desmopressin acetate prescribing information, XGen Pharmaceuticals DJB, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1052a869-b64d-655d-e063-6294a90ad0e2) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Minirin Melt added as a quotation | Added a sourced section | [Minirin Melt — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/m/minirinmeltwafer.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

