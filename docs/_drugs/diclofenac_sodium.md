---
layout: default
title: Diclofenac Sodium
parent: Model Prediction Only (L5)
nav_order: 168
evidence_level: L5
indication_count: 10
drugbank_id: DB00586
monitor_inn: "Diclofenac"
predicted_indications: ["hypotrichosis simplex of the scalp", "acromesomelic dysplasia, Hunter-Thompson type", "pseudoachondroplasia", "brachyolmia", "brachyolmia-amelogenesis imperfecta syndrome", "congenital hypotrichosis milia", "myosclerosis", "diffuse alopecia areata", "juvenile idiopathic arthritis", "WHIM syndrome"]
last_modified_at: 2026-12-23
description: "Diclofenac Sodium: predicted new indication Hypotrichosis simplex of the scalp (evidence level L5). In New Zealand: 11 Pharmac Schedule items"
---

# Diclofenac Sodium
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

## Diclofenac Sodium: Hypotrichosis simplex of the scalp
{: .text-alpha }

## One-Sentence Summary

Diclofenac sodium is a non-steroidal anti-inflammatory drug (NSAID) that blocks the cyclo-oxygenase (COX) enzymes. The TxGNN model predicts it may be useful for **hypotrichosis simplex of the scalp** (score 0.9969). **No clinical trials and no publications** in the data compiled for this report support this prediction, so it rests on the model output alone.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Hypotrichosis simplex of the scalp |
| TxGNN Prediction Score | 0.9969 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (11 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 11 |
| Number of Authorizations | 11 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for diclofenac sodium: "Diclofenac has analgesic, anti-inflammatory, and antipyretic properties. The mechanism of action of diclofenac, like that of other NSAIDs, is not completely understood but involves inhibition of cyclooxygenase (COX-1 and COX-2)." ([DailyMed: Diclofenac Sodium Delayed Release (diclofenac sodium) prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=10991fe6-fafd-49af-9684-83b447c19c67), label version 2026-06-29; accessed 2026-12-22.) Diclofenac is generally known as a non-selective COX-1/COX-2 inhibitor that reduces prostaglandin-mediated inflammation and pain.

Hypotrichosis simplex of the scalp is a rare inherited hair-follicle disorder. It is linked to variants in genes such as *CDSN*, *APCDD1* and *RPL21*. COX inhibition does not act on these genetic defects, and the review of this prediction found no plausible mechanistic link. The high TxGNN score appears to be a model artifact rather than a signal backed by biology or clinical data.

Prostaglandin pathways do influence hair growth in some conditions. That link is speculative here, and nothing in the compiled data connects diclofenac to this disease. The prediction should be treated as a hypothesis only.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

Currently no related literature available.

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2694352 | Diclofenac Devatis | Diclofenac sodium | Eye drops 0.1%, single dose | Yes |
| 2694360 | Diclofenac Devatis | Diclofenac sodium | Eye drops 0.1%, single dose | Yes |
| 263486 | Voltaren | Diclofenac sodium | Inj 25 mg per ml, 3 ml ampoule | Yes |
| 747750 | Voltaren | Diclofenac sodium | Suppos 100 mg | Yes |
| 645931 | Voltaren | Diclofenac sodium | Suppos 12.5 mg | Yes |
| 645958 | Voltaren | Diclofenac sodium | Suppos 25 mg | Yes |
| 747742 | Voltaren | Diclofenac sodium | Suppos 50 mg | Yes |
| 269905 | Voltaren D | Diclofenac sodium | Tab 50 mg dispersible | Yes |
| 2355981 | Diclofenac Sandoz | Diclofenac sodium | Tab EC 25 mg | Yes |
| 2356007 | Diclofenac Sandoz | Diclofenac sodium | Tab EC 50 mg | Yes |
| 2140276 | Voltaren SR | Diclofenac sodium | Tab long-acting 75 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

Products are available as:

- **Ophthalmic:** single-dose eye drops 0.1%
- **Injection:** 25 mg per ml, 3 ml ampoule
- **Suppositories:** 12.5 mg, 25 mg, 50 mg and 100 mg
- **Oral tablets:** dispersible 50 mg, enteric-coated 25 mg and 50 mg, and long-acting 75 mg

Brands on the register include Voltaren, Voltaren D, Voltaren SR, Diclofenac Sandoz and Diclofenac Devatis. None of the local records carry approved-indication text. No topical formulation for scalp use appears among the listed dosage forms.

---

## Safety Considerations

Please refer to the package insert for safety information.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has no supporting clinical trials or publications, and no plausible mechanistic link between COX inhibition and this inherited hair disorder. The evidence level is L5, which does not justify further investment at this stage.

**To proceed, the following is needed:**
- A credible biological rationale linking prostaglandin or COX pathways to hair-follicle development in this disorder
- Preclinical or mechanistic studies that directly address hypotrichosis simplex of the scalp
- Mechanism-of-action data for diclofenac from a source such as DrugBank
- Package insert warnings and contraindications from Medsafe, to allow safety screening
- A route-of-administration assessment, since no scalp-directed formulation is currently listed in New Zealand

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-22 | "Detailed mechanism-of-action data was not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Diclofenac Sodium Delayed Release (diclofenac sodium) prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=10991fe6-fafd-49af-9684-83b447c19c67) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

